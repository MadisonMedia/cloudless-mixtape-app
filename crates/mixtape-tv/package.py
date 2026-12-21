"""Packs the web app in webos/ and the service into an .ipk, as webOS installs it.

An .ipk is an ar archive of two tar files, like a .deb. Usage: package.py SERVICE OUTPUT
"""

import io
import json
import sys
import tarfile
from pathlib import Path

WEBOS = Path(__file__).parent / "webos"
# webOS 5 refuses a package ("ipk verified failed") whose files are dated 1970 or just now.
DATE = 1766000000


def tar(files: dict[str, tuple[bytes, int]]) -> bytes:
    """A .tar.gz with every directory on the way."""
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w:gz", format=tarfile.GNU_FORMAT) as archive:
        seen = set()
        for name, (data, mode) in files.items():
            for parent in reversed(Path(name).parents[:-1]):
                if parent not in seen:
                    seen.add(parent)
                    entry = tarfile.TarInfo(f"./{parent}")
                    entry.type, entry.mode, entry.mtime = tarfile.DIRTYPE, 0o755, DATE
                    archive.addfile(entry)
            entry = tarfile.TarInfo(f"./{name}")
            entry.size, entry.mode, entry.mtime = len(data), mode, DATE
            archive.addfile(entry, io.BytesIO(data))
    return out.getvalue()


def ar(members: dict[str, bytes]) -> bytes:
    out = b"!<arch>\n"
    for name, data in members.items():
        out += f"{name:<16}{0:<12}{0:<6}{0:<6}{100644:<8}{len(data):<10}`\n".encode() + data
        out += b"\n" * (len(data) % 2)
    return out


def main() -> None:
    service, output = Path(sys.argv[1]), Path(sys.argv[2])
    info = json.loads((WEBOS / "appinfo.json").read_text())
    app, version = info["id"], info["version"]
    data = {f"usr/palm/applications/{app}/{f.name}": (f.read_bytes(), 0o644) for f in sorted(WEBOS.iterdir())}
    data[f"usr/palm/applications/{app}/service/mixtape-tv"] = (service.read_bytes(), 0o755)
    package = json.dumps({"id": app, "version": version, "app": app}).encode()
    data[f"usr/palm/packages/{app}/packageinfo.json"] = (package, 0o644)
    size = sum(len(content) for content, _ in data.values())
    control = (
        f"Package: {app}\nVersion: {version}\nSection: misc\nPriority: optional\nArchitecture: all\n"
        f"Installed-Size: {size}\nMaintainer: {info['vendor']}\nDescription: {info['title']}\n"
        "webOS-Package-Format-Version: 2\n"
    ).encode()
    output.write_bytes(
        ar({"debian-binary": b"2.0\n", "control.tar.gz": tar({"control": (control, 0o644)}), "data.tar.gz": tar(data)})
    )
    print(f"{output}: {output.stat().st_size // 1024} KB")


main()
