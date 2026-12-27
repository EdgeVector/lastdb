#!/usr/bin/env python3
"""Build and link a separate Swift consumer against the LastDB package.

With --zip, unpack that archive into a temporary copy of the package.
Without --zip, use the repository package as it is: a local XCFramework when
present, otherwise the released binary named by Package.swift.
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import shutil
import subprocess
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[2]

# Exercises the handle type and module-qualified names so a LastDB / LastDBNode
# collision would fail the consumer build.
CONSUMER = r'''import Foundation
import LastDB

struct ConsumerAlbum: Codable, Sendable {
    var title: String
}

@main
struct Consumer {
    static func main() async throws {
        let directory = URL(fileURLWithPath: CommandLine.arguments.dropFirst().first ?? "")
        // Module types must resolve as LastDB.<Type> without class shadowing.
        let _: LastDB.Configuration = LastDB.Configuration(
            dataDirectory: directory,
            allowGenerate: false,
            keychainService: "com.example.app.node",
            keychainAccount: "seed",
            keychainAccessibility: .afterFirstUnlockThisDeviceOnly
        )
        let _: LastDB.LastDBNode.Type = LastDBNode.self
        let _: LastDB.KeychainSeedStore = KeychainSeedStore(
            accessibility: .afterFirstUnlockThisDeviceOnly
        )
        let _: LastDB.KeychainAccessibility = .whenUnlockedThisDeviceOnly
        let store: any LastDB.SeedStore = MemorySeedStore()
        let db = try await LastDBNode.open(
            Configuration(
                dataDirectory: directory,
                seedStore: store,
                allowGenerate: true
            )
        )
        let databases = try db.listDatabases()
        if let database = databases.first {
            _ = try await db.putRecord(
                database: database.id,
                schema: "social/Album",
                hash: "album",
                record: ConsumerAlbum(title: "Swift")
            )
            let _: (StoredRecord, ConsumerAlbum)? = try await db.getRecord(
                database: database.id,
                schema: "social/Album",
                hash: "album"
            )
        }
        _ = try await db.syncChanged()
        try await db.close()

        let pairing = try LastDBPairing(Configuration(dataDirectory: directory))
        try pairing.cancel()
    }
}
'''

REQUIRED_LINKER = (
    '.linkedFramework("SystemConfiguration")',
    '.linkedFramework("Security")',
    '.linkedFramework("CoreServices")',
    '.linkedLibrary("c++")',
    '.linkedLibrary("z")',
    '.linkedLibrary("iconv")',
    '.linkedLibrary("resolv")',
)


def run(*args: str, cwd: pathlib.Path | None = None) -> None:
    print("+", " ".join(args), flush=True)
    subprocess.run(args, cwd=cwd, check=True)


def assert_linker_settings(package: pathlib.Path) -> None:
    body = (package / "Package.swift").read_text(encoding="utf-8")
    for snippet in REQUIRED_LINKER:
        if snippet not in body:
            raise SystemExit(f"Package.swift missing linker setting {snippet}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--zip", type=pathlib.Path, help="XCFramework archive to unpack")
    parser.add_argument(
        "--package",
        type=pathlib.Path,
        default=ROOT,
        help="Package directory to consume",
    )
    parser.add_argument(
        "--ios",
        action="store_true",
        help="Also build the consumer for the iOS simulator",
    )
    args = parser.parse_args()

    with tempfile.TemporaryDirectory(prefix="lastdb-swift-consumer-") as temporary:
        temp = pathlib.Path(temporary)
        package = args.package.resolve()
        if args.zip:
            package = temp / "lastdb"
            (package / "swift").mkdir(parents=True)
            shutil.copy2(args.package / "Package.swift", package / "Package.swift")
            shutil.copytree(args.package / "swift" / "Sources", package / "swift" / "Sources")
            run("ditto", "-x", "-k", str(args.zip.resolve()), str(package / "swift"))
            if not (package / "swift" / "LastDBFFI.xcframework" / "Info.plist").is_file():
                raise SystemExit("archive does not contain LastDBFFI.xcframework at its root")

        assert_linker_settings(package)

        if package.name.lower() != "lastdb":
            alias = temp / "alias" / "lastdb"
            alias.parent.mkdir()
            alias.symlink_to(package, target_is_directory=True)
            package = alias

        consumer = temp / "consumer"
        sources = consumer / "Sources" / "Consumer"
        sources.mkdir(parents=True)
        (sources / "Consumer.swift").write_text(CONSUMER, encoding="utf-8")
        (consumer / "Package.swift").write_text(
            "// swift-tools-version: 5.9\n"
            "import PackageDescription\n\n"
            "let package = Package(\n"
            '    name: "Consumer",\n'
            "    platforms: [.iOS(.v17), .macOS(.v14)],\n"
            f"    dependencies: [.package(path: {json.dumps(str(package))})],\n"
            "    targets: [\n"
            '        .executableTarget(\n'
            '            name: "Consumer",\n'
            '            dependencies: [.product(name: "LastDB", package: "lastdb")]\n'
            "        ),\n"
            "    ]\n"
            ")\n",
            encoding="utf-8",
        )
        readme_path = args.package / "swift" / "README.md"
        if not readme_path.is_file():
            # The standalone distribution package has the same API; compile the
            # monorepo quickstart against it.
            readme_path = ROOT / "swift" / "README.md"
        readme = readme_path.read_text(encoding="utf-8")
        examples = re.findall(r"```swift\n(.*?)```", readme, re.S)
        quickstart = [example for example in examples if "func demo(" in example]
        if len(quickstart) != 1:
            raise SystemExit("swift/README.md must contain one quickstart demo")
        if "LastDBNode.open" not in quickstart[0]:
            raise SystemExit("swift/README.md quickstart must open LastDBNode")
        (sources / "Quickstart.swift").write_text(quickstart[0], encoding="utf-8")
        run("swift", "build", "--package-path", str(consumer), "-c", "debug")
        if args.ios:
            run(
                "xcodebuild",
                "build",
                "-scheme",
                "LastDB",
                "-destination",
                "generic/platform=iOS Simulator",
                "-derivedDataPath",
                str(temp / "ios-derived-data"),
                "CODE_SIGNING_ALLOWED=NO",
                "-quiet",
                cwd=package,
            )


if __name__ == "__main__":
    main()
