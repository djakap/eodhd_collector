"""Regression coverage for QCF-017 backup identity and transport."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import logging
import yaml

import pytest

import db.integrity_check as integrity
import flows.backup_flow as backup_flow


ROOT = Path(__file__).resolve().parents[1]


class _Cursor:
    def close(self):
        pass


class _Connection:
    def cursor(self):
        return _Cursor()


def _fingerprint(partition="2026", **changes):
    value = {
        "partition": partition,
        "rows": 10,
        "min_timestamp": "2026-01-01 00:00:00",
        "max_timestamp": "2026-12-31 00:00:00",
        "checksum": 123.0,
        "disk_bytes": 4096,
    }
    value.update(changes)
    return value


def _entry(*fingerprints, **changes):
    value = {
        "rows": sum(fp["rows"] for fp in fingerprints),
        "timestamp_column": "ts",
        "partitions": len(fingerprints),
        "fingerprints": list(fingerprints),
    }
    value.update(changes)
    return value


def _verify(tmp_path, monkeypatch, expected, actual, *, health_failure=False):
    path = tmp_path / "backup.manifest.json"
    path.write_text(json.dumps({"tables": {"prices": expected}}), encoding="utf-8")

    def fake_entry(_cur, table, ts_col, report, deep=True):
        assert table == "prices"
        assert ts_col == "ts"
        assert deep is True
        if health_failure:
            report.fail("synthetic health finding")
        if isinstance(actual, Exception):
            raise actual
        return actual

    monkeypatch.setattr(integrity, "_build_table_manifest_entry", fake_entry)
    return integrity.verify_manifest(_Connection(), str(path))


def test_t0_identical_manifest_passes(tmp_path, monkeypatch):
    expected = _entry(_fingerprint())
    report = _verify(tmp_path, monkeypatch, expected, expected)

    assert report.exit_code == 0
    assert report.critical == []


def test_t1_checksum_only_mismatch_fails_with_context(tmp_path, monkeypatch):
    expected = _entry(_fingerprint())
    actual = _entry(_fingerprint(checksum=124.0))
    report = _verify(tmp_path, monkeypatch, expected, actual)

    assert report.exit_code == 2
    assert any("prices" in msg and "2026" in msg and "checksum" in msg
               for msg in report.critical)


@pytest.mark.parametrize(
    ("expected", "actual", "message"),
    [
        (_entry(_fingerprint("2025")), _entry(), "partition '2025' missing"),
        (_entry(), _entry(_fingerprint("2027")), "extra partition '2027'"),
    ],
)
def test_t2_t3_missing_and_extra_partitions_fail(
    tmp_path, monkeypatch, expected, actual, message
):
    report = _verify(tmp_path, monkeypatch, expected, actual)

    assert report.exit_code == 2
    assert any(message in msg for msg in report.critical)


@pytest.mark.parametrize("field", ["min_timestamp", "max_timestamp"])
def test_t4_timestamp_mismatch_fails(tmp_path, monkeypatch, field):
    expected = _entry(_fingerprint())
    actual = _entry(_fingerprint(**{field: "2026-06-01 00:00:00"}))
    report = _verify(tmp_path, monkeypatch, expected, actual)

    assert report.exit_code == 2
    assert any(field in msg for msg in report.critical)


@pytest.mark.parametrize(
    ("expected", "actual", "message"),
    [
        (_entry(_fingerprint()), RuntimeError("relation does not exist"), "missing after restore"),
        (_entry(_fingerprint()), _entry(_fingerprint(), rows=11), "rows mismatch"),
        (_entry(_fingerprint()), _entry(_fingerprint(), partitions=2), "partitions mismatch"),
    ],
)
def test_t5_missing_table_and_count_mismatches_fail(
    tmp_path, monkeypatch, expected, actual, message
):
    report = _verify(tmp_path, monkeypatch, expected, actual)

    assert report.exit_code == 2
    assert any(message in msg for msg in report.critical)


def test_t6_disk_bytes_are_not_part_of_identity(tmp_path, monkeypatch):
    expected = _entry(_fingerprint(disk_bytes=4096))
    actual = _entry(_fingerprint(disk_bytes=8192))
    report = _verify(tmp_path, monkeypatch, expected, actual)

    assert report.exit_code == 0


def test_t7_live_health_findings_do_not_change_identity_verdict(tmp_path, monkeypatch):
    expected = _entry(_fingerprint())
    report = _verify(
        tmp_path,
        monkeypatch,
        expected,
        expected,
        health_failure=True,
    )

    assert report.exit_code == 0
    assert report.critical == []


def test_t8_run_and_verify_share_the_manifest_entry_builder(tmp_path, monkeypatch):
    expected = _entry(_fingerprint())
    calls = []

    class EntryCursor:
        def execute(self, statement):
            assert statement == 'SELECT count() FROM "prices"'

        def fetchone(self):
            return (10,)

    parts = [("2026", 10, 4096, True, False, None, None)]
    monkeypatch.setattr(integrity, "check_partitions", lambda *_args: parts)
    monkeypatch.setattr(
        integrity,
        "deep_read_scan",
        lambda *_args: [_fingerprint()],
    )
    assert integrity._build_table_manifest_entry(
        EntryCursor(), "prices", "ts", integrity.IntegrityReport()
    ) == expected

    class Cursor(_Cursor):
        def execute(self, statement):
            assert "FROM tables()" in statement

        def fetchall(self):
            return [("prices", "ts")]

    class Connection:
        def cursor(self):
            return Cursor()

    def fake_entry(_cur, table, ts_col, _report, deep=True):
        calls.append((table, ts_col, deep))
        return expected

    monkeypatch.setattr(integrity, "_build_table_manifest_entry", fake_entry)
    monkeypatch.setattr(integrity, "check_wal_health", lambda *_args: None)
    monkeypatch.setattr(integrity, "check_timestamp_sanity", lambda *_args: None)
    monkeypatch.setattr(integrity, "check_partition_bounds", lambda *_args: None)
    monkeypatch.setattr(integrity, "check_table_bloat", lambda *_args: None)
    monkeypatch.setattr(integrity, "check_ohlc_validity", lambda *_args: None)

    generated = integrity.run_checks(Connection())
    assert generated.manifest["tables"]["prices"] == expected
    assert set(generated.manifest["tables"]["prices"]) == {
        "rows", "timestamp_column", "partitions", "fingerprints"
    }

    path = tmp_path / "backup.manifest.json"
    path.write_text(json.dumps({"tables": {"prices": expected}}), encoding="utf-8")
    verified = integrity.verify_manifest(Connection(), str(path))

    assert verified.exit_code == 0
    assert calls == [("prices", "ts", True), ("prices", "ts", True)]


def _write_docker_stub(path):
    path.write_text(
        """#!/bin/sh
set -eu
if [ "$1" = "inspect" ]; then
    echo true
    exit 0
fi
if [ "$1" != "exec" ]; then
    exit 2
fi
shift
shift
case "$1" in
    sh)
        for file in "$FAKE_BACKUP_DIR"/questdb_backup_*.tar.gz; do
            [ -e "$file" ] || continue
            echo "/backup/$(basename "$file")"
        done | sort
        ;;
    cat)
        if [ "$(basename "$2")" = "${FAKE_FAIL_NAME:-}" ]; then
            printf partial
            exit 3
        fi
        cat "$FAKE_BACKUP_DIR/$(basename "$2")"
        ;;
    test)
        [ "$2" = "-f" ]
        [ -f "$FAKE_BACKUP_DIR/$(basename "$3")" ]
        ;;
    *)
        exit 2
        ;;
esac
""",
        encoding="utf-8",
    )
    path.chmod(0o755)


def _copy_fixture(tmp_path):
    project = tmp_path / "project"
    scripts = project / "scripts"
    source = tmp_path / "container"
    bin_dir = tmp_path / "bin"
    scripts.mkdir(parents=True)
    source.mkdir()
    bin_dir.mkdir()
    shutil.copy2(ROOT / "scripts/copy_backup.sh", scripts / "copy_backup.sh")
    _write_docker_stub(bin_dir / "docker")
    env = os.environ.copy()
    env["PATH"] = f"{bin_dir}:{env['PATH']}"
    env["FAKE_BACKUP_DIR"] = str(source)
    return project, source, env


def _write_pair(source, stem):
    (source / f"{stem}.tar.gz").write_text(f"archive:{stem}", encoding="utf-8")
    (source / f"{stem}.manifest.json").write_text(f"manifest:{stem}", encoding="utf-8")


def test_t9_copy_script_moves_pairs_and_reports_missing_manifests(tmp_path):
    project, source, env = _copy_fixture(tmp_path)
    stem = "questdb_backup_2026-09-27_125240"
    _write_pair(source, stem)

    first = subprocess.run(
        [project / "scripts/copy_backup.sh"], env=env, text=True, capture_output=True
    )
    assert first.returncode == 0
    assert (project / f"backups/{stem}.tar.gz").exists()
    manifest = project / f"backups/{stem}.manifest.json"
    assert manifest.exists()

    manifest.unlink()
    second = subprocess.run(
        [project / "scripts/copy_backup.sh"], env=env, text=True, capture_output=True
    )
    assert second.returncode == 0
    assert manifest.exists()

    missing = "questdb_backup_2026-09-28_000000"
    (source / f"{missing}.tar.gz").write_text("orphan archive", encoding="utf-8")
    third = subprocess.run(
        [project / "scripts/copy_backup.sh"], env=env, text=True, capture_output=True
    )
    assert third.returncode != 0
    assert (project / f"backups/{missing}.tar.gz").exists()
    assert f"ERROR {missing}.manifest.json" in third.stdout


def test_t9_latest_copies_only_the_newest_pair(tmp_path):
    project, source, env = _copy_fixture(tmp_path)
    old = "questdb_backup_2026-09-27_000000"
    new = "questdb_backup_2026-09-28_000000"
    _write_pair(source, old)
    _write_pair(source, new)

    result = subprocess.run(
        [project / "scripts/copy_backup.sh", "--latest"],
        env=env,
        text=True,
        capture_output=True,
    )

    assert result.returncode == 0
    assert not (project / f"backups/{old}.tar.gz").exists()
    assert not (project / f"backups/{old}.manifest.json").exists()
    assert (project / f"backups/{new}.tar.gz").exists()
    assert (project / f"backups/{new}.manifest.json").exists()


def test_t10_compose_uses_external_named_backup_volume():
    compose_text = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "      - backups:/backup\n" in compose_text
    assert "./backups:/backup" not in compose_text
    assert (
        "  backups:\n"
        "    name: eodhd_collector_backups\n"
        "    external: true\n"
    ) in compose_text


def _hardlink_backup(tmp_path, monkeypatch):
    data = tmp_path / "questdb-data"
    backup_dir = tmp_path / "backup"
    data.mkdir()
    backup_dir.mkdir()
    (data / "a").write_bytes(b"a" * 100)
    os.link(data / "a", data / "a_link")
    monkeypatch.setattr(backup_flow, "QUESTDB_DATA_PATH", data)
    monkeypatch.setattr(backup_flow, "BACKUP_DIR", backup_dir)
    monkeypatch.setattr(backup_flow, "get_run_logger", lambda: logging.getLogger("backup-test"))
    return backup_flow.create_backup.fn("questdb_backup_test")


def test_t11_nonempty_hardlink_tree_verifies(tmp_path, monkeypatch):
    backup = _hardlink_backup(tmp_path, monkeypatch)
    with tarfile.open(backup["path"], "r:gz") as tar:
        assert any(member.islnk() for member in tar)
    verified = backup_flow.verify_archive.fn(backup)
    assert verified == {"verified_files": backup["source_files"],
                        "verified_bytes": backup["source_bytes"]}
    assert backup["source_files"] == 2
    assert backup["source_bytes"] == 200


def test_t12_short_missing_unresolved_and_byte_shortfall_fail(tmp_path, monkeypatch):
    backup = _hardlink_backup(tmp_path, monkeypatch)
    original = Path(backup["path"])
    original_bytes = original.read_bytes()

    original.write_bytes(original_bytes[:len(original_bytes) // 2])
    with pytest.raises((RuntimeError, tarfile.TarError, EOFError, OSError)):
        backup_flow.verify_archive.fn(backup)
    original.write_bytes(original_bytes)

    # A complete gzip containing fewer regular members still fails the count.
    missing = original.with_name("missing.tar.gz")
    with tarfile.open(missing, "w:gz") as tar:
        for name in ("questdb-data", "questdb-data/a"):
            source = tmp_path / name
            tar.add(source, arcname=name, recursive=False)
    with pytest.raises(RuntimeError, match="Archive incomplete"):
        backup_flow.verify_archive.fn({**backup, "path": str(missing)})

    unresolved = original.with_name("unresolved.tar.gz")
    with tarfile.open(unresolved, "w:gz") as tar:
        member = tarfile.TarInfo("questdb-data/a_link")
        member.type = tarfile.LNKTYPE
        member.linkname = "questdb-data/missing"
        tar.addfile(member)
    with pytest.raises(RuntimeError, match="questdb-data/a_link.*questdb-data/missing"):
        backup_flow.verify_archive.fn({**backup, "path": str(unresolved)})

    with pytest.raises(RuntimeError, match="Archive size mismatch"):
        backup_flow.verify_archive.fn({**backup, "source_bytes": backup["source_bytes"] + 1})


def test_t13_manifest_counts_include_hardlink_paths(tmp_path, monkeypatch):
    backup = _hardlink_backup(tmp_path, monkeypatch)
    verified = backup_flow.verify_archive.fn(backup)
    manifest_path = backup_flow.write_manifest.fn("questdb_backup_test", {"tables": {}}, backup, verified)
    stored = json.loads(Path(manifest_path).read_text(encoding="utf-8"))["archive"]
    with tarfile.open(backup["path"], "r:gz") as tar:
        members = list(tar)
    assert sum(member.isfile() or member.islnk() for member in members) == 2
    assert stored["source_files"] == stored["verified_files"] == 2
    assert stored["source_bytes"] == stored["verified_bytes"] == 200


def _indexed_crlf_paths(repository):
    result = subprocess.run(
        ["git", "ls-files", "--eol"], cwd=repository, check=True,
        text=True, capture_output=True,
    )
    return [line.split("\t", 1)[1] for line in result.stdout.splitlines()
            if line.split("\t", 1)[0].split()[0] in {"i/crlf", "i/mixed"}]


def test_t14_tracked_line_endings_are_lf_with_positive_control(tmp_path):
    assert (ROOT / ".gitattributes").read_text(encoding="utf-8").splitlines()[-1] == "* text=auto eol=lf"
    assert _indexed_crlf_paths(ROOT) == []
    paths = subprocess.run(["git", "ls-files", "-z"], cwd=ROOT, check=True, capture_output=True).stdout
    attrs = subprocess.run(
        ["git", "check-attr", "-z", "--stdin", "eol"], cwd=ROOT, input=paths,
        check=True, capture_output=True,
    ).stdout.split(b"\0")
    assert all(attrs[index + 2] == b"lf" for index in range(0, len(attrs) - 1, 3))

    control = tmp_path / "control"
    control.mkdir()
    subprocess.run(["git", "init", "-q", str(control)], check=True)
    (control / "crlf.txt").write_bytes(b"one\r\ntwo\r\n")
    subprocess.run(["git", "-c", "core.autocrlf=false", "add", "crlf.txt"], cwd=control, check=True)
    subprocess.run([
        "git", "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
        "commit", "-qm", "control",
    ], cwd=control, check=True)
    assert _indexed_crlf_paths(control) == ["crlf.txt"]


def test_t16_archive_uses_partial_name_until_tar_closes(tmp_path, monkeypatch):
    data = tmp_path / "questdb-data"
    output = tmp_path / "backup"
    data.mkdir()
    output.mkdir()
    (data / "a").write_bytes(b"payload")
    monkeypatch.setattr(backup_flow, "QUESTDB_DATA_PATH", data)
    monkeypatch.setattr(backup_flow, "BACKUP_DIR", output)
    monkeypatch.setattr(backup_flow, "get_run_logger", lambda: logging.getLogger("backup-test"))
    final = output / "questdb_backup_test.tar.gz"
    partial = output / "questdb_backup_test.tar.gz.partial"
    original_add = tarfile.TarFile.add

    def check_while_adding(tar, *args, **kwargs):
        assert partial.exists()
        assert not final.exists()
        assert not partial.match("questdb_backup_*.tar.gz")
        return original_add(tar, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(tarfile.TarFile, "add", check_while_adding)
        result = backup_flow.create_backup.fn("questdb_backup_test")
    assert result["path"] == str(final)
    assert final.exists()
    assert not partial.exists()

    final.unlink()

    def fail_while_adding(tar, *args, **kwargs):
        assert partial.exists() and not final.exists()
        raise RuntimeError("synthetic tar failure")

    with monkeypatch.context() as patch:
        patch.setattr(tarfile.TarFile, "add", fail_while_adding)
        with pytest.raises(RuntimeError, match="synthetic tar failure"):
            backup_flow.create_backup.fn("questdb_backup_test")
    assert not final.exists()
    assert not partial.exists()


def test_t17_rotation_removes_orphans_and_stale_partials(tmp_path, monkeypatch):
    output = tmp_path / "backup"
    output.mkdir()
    monkeypatch.setattr(backup_flow, "BACKUP_DIR", output)
    monkeypatch.setattr(backup_flow, "get_run_logger", lambda: logging.getLogger("backup-test"))
    good = output / "questdb_backup_2026-01-01.tar.gz"
    good.write_bytes(b"archive")
    manifest = output / "questdb_backup_2026-01-01.manifest.json"
    manifest.write_text("{}", encoding="utf-8")
    orphan = output / "questdb_backup_2026-01-02.tar.gz"
    orphan.write_bytes(b"unverified")
    stale = output / "questdb_backup_2026-01-03.tar.gz.partial"
    stale.write_bytes(b"incomplete")
    backup_flow.cleanup_old_backups.fn(1)
    assert good.exists() and manifest.exists()
    assert not orphan.exists() and not stale.exists()


@pytest.mark.parametrize("failed_suffix", ["tar.gz", "manifest.json"])
def test_t18_failed_copy_cleans_partial_and_retry_succeeds(tmp_path, failed_suffix):
    project, source, env = _copy_fixture(tmp_path)
    stem = "questdb_backup_2026-09-27_125240"
    _write_pair(source, stem)
    (source / f"{stem}.tar.gz.partial").write_bytes(b"unfinished")
    env["FAKE_FAIL_NAME"] = f"{stem}.{failed_suffix}"
    failed = subprocess.run(
        [project / "scripts/copy_backup.sh"], env=env, text=True, capture_output=True
    )
    assert failed.returncode != 0
    destination = project / "backups"
    assert not (destination / f"{stem}.{failed_suffix}").exists()
    assert list(destination.glob("*.partial")) == []
    assert not (destination / f"{stem}.tar.gz.partial").exists()

    env.pop("FAKE_FAIL_NAME")
    retried = subprocess.run(
        [project / "scripts/copy_backup.sh"], env=env, text=True, capture_output=True
    )
    assert retried.returncode == 0
    assert (destination / f"{stem}.tar.gz").read_bytes() == (source / f"{stem}.tar.gz").read_bytes()
    assert (destination / f"{stem}.manifest.json").read_bytes() == (source / f"{stem}.manifest.json").read_bytes()
    assert list(destination.glob("*.partial")) == []


def test_t19_backup_copy_schedule_and_deployment_contract():
    deployments = yaml.safe_load((ROOT / "prefect.yaml").read_text(encoding="utf-8"))["deployments"]
    copy = next(item for item in deployments if item["name"] == "backup-copy")
    backup = next(item for item in deployments if item["name"] == "questdb-backup")
    assert copy["parameters"] == {"latest_only": True}
    assert copy["work_pool"]["name"] == "host-pool"
    assert copy["pull"] == [{"prefect.deployments.steps.set_working_directory": {
        "directory": "/home/djp/quant/eodhd_collector"
    }}]
    assert copy["schedules"] == [{
        "cron": "40 8 * * 1", "timezone": "Asia/Jakarta", "active": True,
        "parameters": {"latest_only": False},
    }]
    assert backup["schedules"] == [{
        "cron": "5 8 * * 1", "timezone": "Asia/Jakarta", "active": True,
    }]
    backup_minute, backup_hour, backup_dom, backup_month, backup_weekday = backup["schedules"][0]["cron"].split()
    copy_minute, copy_hour, copy_dom, copy_month, copy_weekday = copy["schedules"][0]["cron"].split()
    assert (backup_dom, backup_month, backup_weekday) == (copy_dom, copy_month, copy_weekday) == ("*", "*", "1")
    # The archive takes up to 29 minutes. A larger gap still lets it finish first.
    assert int(copy_hour) * 60 + int(copy_minute) - int(backup_hour) * 60 - int(backup_minute) >= 30


def test_t20_prefect_both_registration_paths_keep_schedule(tmp_path):
    from prefect.cli.deploy import _config, _schedules

    worker_script = (ROOT / "scripts/run_host_worker.sh").read_text(encoding="utf-8")
    assert "--name backup-copy" in worker_script
    assert all(flag not in worker_script for flag in ("--cron", "--interval", "--rrule", "--timezone"))

    def replay(path):
        configs, _actions = _config._load_deploy_configs_and_actions(path)
        all_config = next(config for config in _config._pick_deploy_configs(
            configs, deploy_all=True
        ) if config["name"] == "backup-copy")
        host_configs = _config._pick_deploy_configs(configs, names=["backup-copy"])
        assert len(host_configs) == 1
        host_config, _variables = _config._apply_cli_options_to_deploy_config(
            host_configs[0], {
                "names": ["backup-copy"], "work_pool_name": "host-pool",
                "param": ["latest_only=true"],
            },
        )
        assert host_config["parameters"] == {"latest_only": True}
        assert host_config["work_pool"]["name"] == "host-pool"
        return [_schedules._construct_schedules(config, {}) for config in (all_config, host_config)]

    expected = replay(ROOT / "prefect.yaml")
    for schedules in expected:
        assert len(schedules) == 1
        assert schedules[0]["schedule"].cron == "40 8 * * 1"
        assert schedules[0]["schedule"].timezone == "Asia/Jakarta"
        assert schedules[0]["active"] is True
        assert schedules[0]["parameters"] == {"latest_only": False}

    control = yaml.safe_load((ROOT / "prefect.yaml").read_text(encoding="utf-8"))
    next(config for config in control["deployments"] if config["name"] == "backup-copy")["schedules"] = []
    control_path = tmp_path / "prefect.yaml"
    control_path.write_text(yaml.safe_dump(control), encoding="utf-8")
    assert replay(control_path) == [[], []]
