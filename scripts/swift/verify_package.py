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

CONSUMER = r'''import Foundation
import LastDB

struct ConsumerAlbum: Codable, Sendable {
    var title: String
}

@main
struct Consumer {
    static func main() async throws {
        let directory = URL(fileURLWithPath: CommandLine.arguments.dropFirst().first ?? "")
        let db = try await LastDB.open(
            Configuration(dataDirectory: directory, seedStore: MemorySeedStore())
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
        let report: SyncReport = try await db.sync(budget: .seconds(1))
        for database in report.databases where database.outcome == .ok {
            let page: ChangesPage = try await db.changes(database: database.id)
            print(database.unsent, page.through)
        }
        try await db.close()

        let pairing = try LastDBPairing(Configuration(dataDirectory: directory))
        try pairing.cancel()
    }
}
'''


def run(*args: str, cwd: pathlib.Path | None = None) -> None:
    print("+", " ".join(args), flush=True)
    subprocess.run(args, cwd=cwd, check=True)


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
        readme = (args.package / "swift" / "README.md").read_text(encoding="utf-8")
        examples = re.findall(r"```swift\n(.*?)```", readme, re.S)
        quickstart = [example for example in examples if "func demo(" in example]
        if len(quickstart) != 1:
            raise SystemExit("swift/README.md must contain one quickstart demo")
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
