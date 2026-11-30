import contextlib
from dataclasses import dataclass
import errno
import fcntl
import fnmatch
import os
from pathlib import Path, PurePosixPath
import shutil
import stat
import sys
import tarfile
import tempfile

from .common import absolute_path, integer, response, run_safely, string_list, string_value

TRANSFER_END = ".batch-cli-end"
TRANSFER_END_TYPE = b"Z"
_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW


def transfer_spec(request):
    root = absolute_path(request.get("work_root"), "work_root")
    action = request["action"]
    direction = request.get("direction", "push" if action in ("sync", "relay_push") else "pull")
    if direction not in ("push", "pull") or (
        action not in ("sync", "mirror") and direction != ("push" if action == "relay_push" else "pull")
    ):
        raise ValueError("Invalid transfer direction for this action")
    file_key = {"relay_pull": "remote_src_path", "relay_push": "remote_dst_path"}.get(action)
    if file_key and (file_key in request or "local_cache_path" in request):
        remote = Path(string_value(request.get(file_key), file_key))
        if ".." in remote.parts or not (root / remote).is_relative_to(root) or root / remote == root:
            raise ValueError(f"{file_key} must be a file under work_root")
        local = absolute_path(request.get("local_cache_path"), "local_cache_path")
        stage = request.get("stage_dst_path")
        if action == "relay_push" and stage not in (None, ""):
            stage = str(absolute_path(stage, "stage_dst_path"))
        else:
            stage = None
        limit = request.get("max_bytes")
        return {"root": str(root), "remote": str(root / remote), "local": str(local),
                "direction": direction, "max_bytes": None if limit is None else integer(limit, "max_bytes"),
                "file": True, "stage": stage, "excludes": []}
    source = request.get("source", request.get("src", request.get("source_dir")))
    destination = request.get("destination", request.get("dst", request.get("destination_dir")))
    remote_default, local_default = (source, destination) if direction == "pull" else (destination, source)
    remote = request.get("remote_dir", request.get("remote_path", remote_default))
    local = request.get("local_dir", request.get("local_path", local_default))
    mirror = action == "mirror" and "remote_mirror_dir" in request
    if action == "pull":
        remote = request.get("remote_out_dir", remote)
        local = request.get("local_dest_dir", local)
    elif mirror:
        remote = request.get("remote_out_dir")
        local = request["remote_mirror_dir"]
    if remote is None:
        remote = request.get("out_dir", str(root))
    remote = Path(string_value(remote, "remote_dir"))
    if ".." in remote.parts or not (root / remote).is_relative_to(root):
        raise ValueError("remote_dir escapes work_root")
    local = Path(string_value(local, "local_dir"))
    if ".." in local.parts:
        raise ValueError("local_dir cannot contain '..'")
    if mirror:
        local = root / local
        if not local.is_relative_to(root):
            raise ValueError("remote_mirror_dir escapes work_root")
    max_bytes = request.get("max_bytes")
    if max_bytes is not None:
        max_bytes = integer(max_bytes, "max_bytes")
    max_mb = request.get("max_mb")
    if max_mb is not None:
        if type(max_mb) not in (int, float) or not 0 <= max_mb < float("inf"):
            raise ValueError("max_mb must be a finite non-negative number")
        size = int(max_mb * 1024 ** 2)
        max_bytes = size if max_bytes is None else min(size, max_bytes)
    return {
        "root": str(root), "remote": str(root / remote), "local": str(local.absolute()),
        "direction": direction, "max_bytes": max_bytes, "mirror": mirror,
        "excludes": string_list(request.get("excludes", []), "excludes"),
    }


def archive_parts(name):
    path = PurePosixPath(name)
    if (not path.parts or path.is_absolute() or ".." in path.parts or
            "\0" in name or "\\" in name):
        raise ValueError(f"Unsafe archive path {name!r}")
    return path.parts


def excluded(parts, patterns):
    for index, component in enumerate(parts):
        path = "/".join(parts[:index + 1])
        if any(fnmatch.fnmatchcase(path, pattern.removeprefix("./").rstrip("/")) or
               ("/" not in pattern.rstrip("/") and fnmatch.fnmatchcase(component, pattern.rstrip("/")))
               for pattern in patterns):
            return True
    return False


def check_size(total, limit):
    if limit is not None and total > limit:
        raise ValueError(f"Transfer exceeds the byte limit ({limit})")


def _mkdir_at(name, parent, on_create):
    try:
        os.mkdir(name, mode=0o755, dir_fd=parent)
    except FileExistsError:
        pass
    else:
        if on_create is not None:
            on_create()


@contextlib.contextmanager
def directory_at(name, parent=None, create=False, *, on_create=None):
    if create:
        _mkdir_at(name, parent, on_create)
    fd = os.open(name, _DIRECTORY_FLAGS, dir_fd=parent)
    try:
        yield fd
    finally:
        os.close(fd)


@contextlib.contextmanager
def tree_at(root, path, create=False):
    # Resolve the selected anchor (e.g. /tmp on macOS), then use O_NOFOLLOW.
    relative = path.relative_to(root)
    if create:
        root.mkdir(parents=True, exist_ok=True)
    with contextlib.ExitStack() as stack:
        fd = stack.enter_context(directory_at(root.resolve()))
        for component in relative.parts:
            fd = stack.enter_context(directory_at(component, fd, create=create))
        yield fd


def pack_tree(stream, root, path, spec):
    total = 0

    def pack_directory(archive, fd, prefix=()):
        nonlocal total
        for name in sorted(os.listdir(fd)):
            parts = (*prefix, name)
            member_name = "/".join(parts)
            archive_parts(member_name)
            if excluded(parts, spec["excludes"]):
                continue
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            member = tarfile.TarInfo(member_name)
            member.mode = stat.S_IMODE(info.st_mode) & 0o777
            if stat.S_ISDIR(info.st_mode):
                with directory_at(name, fd) as child_fd:
                    member.type = tarfile.DIRTYPE
                    archive.addfile(member)
                    pack_directory(archive, child_fd, parts)
                continue
            if not stat.S_ISREG(info.st_mode):
                raise ValueError(f"Unsupported source entry {member_name!r}")
            total += pack_file(archive, fd, name, member, spec["max_bytes"], total)

    with tarfile.open(fileobj=stream, mode="w|") as archive:
        if spec.get("file"):
            with tree_at(root, path.parent) as fd:
                pack_file(archive, fd, path.name, tarfile.TarInfo("file"), spec["max_bytes"])
        else:
            with tree_at(root, path) as fd:
                pack_directory(archive, fd)
        end = tarfile.TarInfo(TRANSFER_END)
        end.type = TRANSFER_END_TYPE
        archive.addfile(end)


def pack_file(archive, fd, name, member, limit, total=0):
    file_fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    with os.fdopen(file_fd, "rb") as content:
        opened = os.fstat(content.fileno())
        if not stat.S_ISREG(opened.st_mode):
            raise ValueError(f"Unsupported source entry {name!r}")
        member.mode = stat.S_IMODE(opened.st_mode) & 0o777
        member.size = opened.st_size
        check_size(total + member.size, limit)
        archive.addfile(member, content)
        return member.size


def unpack_tree(stream, stage, spec):
    count = total = 0
    entries = set()
    ended = False
    with tarfile.open(fileobj=stream, mode="r|") as archive:
        for member in archive:
            if ended:
                raise ValueError("Unexpected member after the transfer trailer")
            if member.name == TRANSFER_END and member.type == TRANSFER_END_TYPE and not member.size:
                ended = True
                continue
            parts = archive_parts(member.name)
            if member.type not in (tarfile.REGTYPE, tarfile.AREGTYPE, tarfile.DIRTYPE):
                raise ValueError(f"Unsupported archive member {member.name!r}")
            if spec.get("file") and (parts != ("file",) or not member.isfile()):
                raise ValueError("Expected a single regular relay file")
            if member.size < 0 or (member.isdir() and member.size):
                raise ValueError("Invalid archive member size")
            if parts in entries:
                raise ValueError(f"Duplicate archive member {member.name!r}")
            entries.add(parts)
            if excluded(parts, spec["excludes"]):
                continue
            path = stage.joinpath(*parts)
            if member.isdir():
                path.mkdir(parents=True, exist_ok=True)
                continue
            total += member.size
            check_size(total, spec["max_bytes"])
            path.parent.mkdir(parents=True, exist_ok=True)
            with archive.extractfile(member) as source, path.open("xb") as destination:
                shutil.copyfileobj(source, destination)
            path.chmod((member.mode & 0o777) | stat.S_IRUSR)
            count += 1
    if not ended:
        raise tarfile.ReadError("Archive ended before the transfer trailer")
    if spec.get("file") and count != 1:
        raise ValueError("Relay archive must contain one file")
    return {"files_transferred": count, "bytes_transferred": total}


def install_tree(stage, root, path):
    with _install_files([(root, path)]) as (roots, created, pending):
        root_fd, = roots

        def stage_directory(directory, fd, rel_parts):
            location = _Directory(root_fd, rel_parts, _identity(os.fstat(fd)))
            for item in sorted(directory.iterdir()):
                if item.is_dir():
                    def record_creation():
                        created.append((location, item.name))

                    with directory_at(item.name, fd, create=True, on_create=record_creation) as child:
                        stage_directory(item, child, (*rel_parts, item.name))
                else:
                    _stage_file(item, fd, path.joinpath(*rel_parts, item.name), location, pending)

        stage_directory(stage, root_fd, ())


def _identity(info):
    return info.st_dev, info.st_ino


@contextlib.contextmanager
def _walk_dir(root_fd, rel_parts, created=None):
    fd = os.dup(root_fd)
    try:
        for index, component in enumerate(rel_parts):
            if created is not None:
                location = _Directory(root_fd, rel_parts[:index], _identity(os.fstat(fd)))
                _mkdir_at(component, fd, lambda: created.append((location, component)))
            child_fd = os.open(component, _DIRECTORY_FLAGS, dir_fd=fd)
            os.close(fd)
            fd = child_fd
        yield fd
    finally:
        os.close(fd)


@contextlib.contextmanager
def _reopen_dir(root_fd, rel_parts, expected_identity):
    with _walk_dir(root_fd, rel_parts) as fd:
        if _identity(os.fstat(fd)) != expected_identity:
            raise OSError(errno.ESTALE, "Destination directory changed during transfer",
                          str(Path(*rel_parts)))
        yield fd


@dataclass(frozen=True)
class _Directory:
    root_fd: int
    rel_parts: tuple
    identity: tuple

    def reopen(self):
        return _reopen_dir(self.root_fd, self.rel_parts, self.identity)


def _remove_created(created):
    for location, name in reversed(created):
        with contextlib.suppress(OSError), location.reopen() as fd:
            os.rmdir(name, dir_fd=fd)


@contextlib.contextmanager
def _install_root(root, path):
    path.relative_to(root)
    anchor = root
    while not anchor.exists() and anchor != anchor.parent:
        anchor = anchor.parent
    created = []
    with directory_at(anchor.resolve()) as anchor_fd:
        try:
            with _walk_dir(anchor_fd, path.relative_to(anchor).parts, created) as fd:
                yield fd
        except BaseException:
            _remove_created(created)
            raise


def _lock_directories(fds):
    # Use the destination directory inodes as lock files so there are no
    # reserved names in the transferred data. Closing the root FDs releases them.
    by_identity = {_identity(os.fstat(fd)): fd for fd in fds}
    for identity in sorted(by_identity):
        try:
            fcntl.flock(by_identity[identity], fcntl.LOCK_EX)
        except OSError as error:
            if error.errno not in (errno.ENOTSUP, errno.EOPNOTSUPP, errno.ENOSYS, errno.EINVAL):
                raise


def _regular_file_at(fd, name):
    try:
        existing = os.stat(name, dir_fd=fd, follow_symlinks=False)
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(existing.st_mode):
        raise ValueError(f"Destination is not a regular file: {name!r}")
    return existing


def _stage_file(source, fd, target, location, pending):
    existed = _regular_file_at(fd, target.name) is not None
    temporary = ".batch-cli-" + os.urandom(12).hex()
    temp_fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                      stat.S_IMODE(source.stat().st_mode), dir_fd=fd)
    try:
        with os.fdopen(temp_fd, "wb") as output, source.open("rb") as content:
            shutil.copyfileobj(content, output)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(temporary, dir_fd=fd)
        raise
    pending.append((location, temporary, target, existed))


def _copy_backup(fd, name, backup):
    source_fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    with os.fdopen(source_fd, "rb") as source:
        source_stat = os.fstat(source.fileno())
        if not stat.S_ISREG(source_stat.st_mode):
            raise ValueError(f"Destination is not a regular file: {name!r}")
        mode = stat.S_IMODE(source_stat.st_mode)
        backup_fd = os.open(backup, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                            mode, dir_fd=fd)
        try:
            with os.fdopen(backup_fd, "wb") as output:
                shutil.copyfileobj(source, output)
                output.flush()
                if stat.S_IMODE(os.fstat(output.fileno()).st_mode) != mode:
                    os.fchmod(output.fileno(), mode)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(backup, dir_fd=fd)
            raise


def _backup_file(fd, name):
    backup = ".batch-cli-backup-" + os.urandom(12).hex()
    try:
        os.link(name, backup, src_dir_fd=fd, dst_dir_fd=fd, follow_symlinks=False)
    except OSError as error:
        if error.errno not in (errno.ENOTSUP, errno.EOPNOTSUPP, errno.EXDEV, errno.ENOSYS, errno.EPERM):
            raise
        _copy_backup(fd, name, backup)
    else:
        try:
            _regular_file_at(fd, backup)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(backup, dir_fd=fd)
            raise
    return backup


def _commit_files(pending):
    backups = set()
    applied = []
    try:
        for location, temporary, target, existed in pending:
            name = target.name
            with location.reopen() as fd:
                backup = None
                if existed or _regular_file_at(fd, name) is not None:
                    backup = _backup_file(fd, name)
                    backups.add((location, backup))
                expected = _identity(os.stat(temporary, dir_fd=fd, follow_symlinks=False))
                os.replace(temporary, name, src_dir_fd=fd, dst_dir_fd=fd)
                applied.append((location, target, backup, expected))
    except BaseException as primary_error:
        rollback_issues = []
        for location, target, backup, expected in reversed(applied):
            backups.discard((location, backup))
            name = target.name
            recovery = (f"retained backup {target.with_name(backup)}"
                        if backup is not None else "no backup was created")
            try:
                with location.reopen() as fd:
                    try:
                        current = os.stat(name, dir_fd=fd, follow_symlinks=False)
                    except FileNotFoundError:
                        current = None
                    if current is None or _identity(current) != expected:
                        rollback_issues.append(f"rollback conflict for {target}: target changed; {recovery}")
                    elif backup is None:
                        os.unlink(name, dir_fd=fd)
                    else:
                        os.replace(backup, name, src_dir_fd=fd, dst_dir_fd=fd)
            except OSError as error:
                rollback_issues.append(f"could not roll back {target}: {error}; {recovery}")
        if rollback_issues:
            raise RuntimeError(f"Transfer commit failed ({primary_error}); rollback incomplete: "
                               f"{'; '.join(rollback_issues)}") from primary_error
        raise
    finally:
        for location, backup in backups:
            with contextlib.suppress(OSError), location.reopen() as fd:
                os.unlink(backup, dir_fd=fd)


@contextlib.contextmanager
def _install_files(endpoints):
    created, pending = [], []
    with contextlib.ExitStack() as roots:
        fds = [roots.enter_context(_install_root(root, path)) for root, path in endpoints]
        _lock_directories(fds)
        try:
            try:
                yield fds, created, pending
                _commit_files(pending)
            finally:
                for location, temporary, _, _ in pending:
                    with contextlib.suppress(OSError), location.reopen() as fd:
                        os.unlink(temporary, dir_fd=fd)
        except BaseException:
            _remove_created(created)
            raise


def file_location(path):
    # macOS provides these system-wide aliases. Traverse every component
    # after the alias without following symlinks.
    root = Path(path.anchor)
    if sys.platform == "darwin" and len(path.parts) > 1 and path.parts[1] in ("var", "tmp"):
        root = root / path.parts[1]
    return root, path


def install_transfer(stage, destination, spec, *, remote=False):
    if not spec.get("file"):
        install_tree(stage, *destination)
        return
    endpoints = [destination]
    if remote and spec.get("stage"):
        staged = file_location(Path(spec["stage"]))
        if staged[1] != destination[1]:
            endpoints.append(staged)
    parents = [(root, path.parent) for root, path in endpoints]
    with _install_files(parents) as (fds, _, pending):
        for fd, (_, path) in zip(fds, endpoints):
            location = _Directory(fd, (), _identity(os.fstat(fd)))
            _stage_file(stage / "file", fd, path, location, pending)


def transfer_locations(spec):
    remote_root, remote = Path(spec["root"]), Path(spec["remote"])
    local = Path(spec["local"])
    if spec.get("file"):
        return (remote_root, remote), file_location(local)
    # A local endpoint is explicitly selected by the caller. Refuse a symlink
    # at that endpoint while allowing OS-level aliases among its parents.
    local_root = remote_root if spec.get("mirror") else local.parent
    return (remote_root, remote), (local_root, local)


def transfer_local(spec):
    remote, local = transfer_locations(spec)
    source, destination = (remote, local) if spec.get("mirror") or spec["direction"] == "pull" else (local, remote)
    source_path, target_path = source[1].resolve(), destination[1].resolve()
    if source_path == target_path:
        raise ValueError("Transfer source and destination are the same path")
    if target_path.is_relative_to(source_path) or source_path.is_relative_to(target_path):
        raise ValueError("Transfer source and destination overlap")
    with tempfile.TemporaryFile() as archive, tempfile.TemporaryDirectory() as temporary:
        stage = Path(temporary)
        pack_tree(archive, *source, spec)
        archive.seek(0)
        result = unpack_tree(archive, stage, spec)
        install_transfer(stage, destination, spec, remote=spec["direction"] == "push")
    return response(**result)


def transfer_worker(spec, stream):
    """Return the remote result, or stream a pull archive directly to stdout."""
    if spec.get("mirror"):
        return run_safely(spec, lambda: transfer_local(spec))
    remote, _ = transfer_locations(spec)
    if spec["direction"] == "pull":
        pack_tree(sys.stdout.buffer, *remote, spec)
        return None

    def receive():
        with tempfile.TemporaryDirectory() as temporary:
            stage = Path(temporary)
            result = unpack_tree(stream, stage, spec)
            while stream.read(64 * 1024):
                pass
            install_transfer(stage, remote, spec, remote=True)
            return response(**result)

    return run_safely(spec, receive)
