"""maintenance/add_table_schema.py against a lakeFS stand-in with commits, branches and uncommitted changes."""

import hashlib
import io
import json
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from maintenance import add_table_schema as script
from tools.sharding import shard_qid

QID = "Q1234567890123"
FDO = f"{shard_qid(QID)}/{QID}.fdo.json"
DATA = f"{shard_qid(QID)}/components/a.parquet"


def parquet(*columns):
    buf = io.BytesIO()
    pq.write_table(pa.table({c: ["x"] for c in columns}), buf)
    return buf.getvalue()


def record(modified="1"):
    return json.dumps({"@id": QID, "kernel": {"modified": modified, "fdo:hasComponent": [
        {"componentId": "a.parquet", "mediaType": "application/vnd.apache.parquet"}]}}).encode()


class FakeRepo:
    """``hooks[name]`` are called at "read", "uncommitted" and "merge", to change main underneath the script."""

    def __init__(self):
        self.commits = {"c0": {FDO: record(), DATA: parquet("old")}}
        self.heads = {"main": "c0"}
        self.bases, self.dirty, self.uploads, self.hooks, self.reads = {}, {}, [], {}, []

    def fire(self, name):
        if name in self.hooks:
            self.hooks[name](self)

    def push(self, changes, branch="main"):
        commit = f"c{len(self.commits)}"
        self.commits[commit] = {**self.commits[self.heads[branch]], **changes}
        self.heads[branch] = commit
        return commit

    def ref(self, commit):
        assert commit in self.commits, "reads must name a commit, not a branch"
        def obj(path):
            data = self.commits[commit][path]
            def reader():
                self.reads.append((commit, path))
                buf = io.BytesIO(data)
                self.fire("read")
                return buf
            return SimpleNamespace(reader=lambda **kw: reader(),
                                   stat=lambda: SimpleNamespace(checksum=hashlib.sha256(data).hexdigest()))
        return SimpleNamespace(object=obj)

    def branch(self, name):
        return FakeBranch(self, name)


class FakeBranch:
    def __init__(self, repo, name):
        self.repo, self.name = repo, name

    @property
    def head(self):
        return SimpleNamespace(id=self.repo.heads[self.name])

    def create(self, source):
        assert self.name not in self.repo.heads
        self.repo.heads[self.name] = self.repo.bases[self.name] = source
        return self

    def object(self, path):
        def upload(data, **kwargs):
            assert self.name != "main", "never upload to main"
            self.repo.uploads.append(path)
            self.repo.dirty.setdefault(self.name, {})[path] = data if isinstance(data, bytes) else data.encode()
        return SimpleNamespace(upload=upload)

    def uncommitted(self):
        if self.name == "main":
            self.repo.fire("uncommitted")
        return list(self.repo.dirty.get(self.name, {}))

    def commit(self, message):
        self.repo.push(self.repo.dirty.pop(self.name), self.name)

    def merge_into(self, target):
        repo = self.repo
        repo.fire("merge")
        base, ours = repo.commits[repo.bases[self.name]], repo.commits[repo.heads[self.name]]
        theirs = repo.commits[repo.heads[target]]
        changes = {p: d for p, d in ours.items() if base.get(p) != d}
        if any(theirs[p] not in (base[p], d) for p, d in changes.items()):
            raise RuntimeError("merge conflict")
        return repo.push(changes, target)

    def delete(self):
        del self.repo.heads[self.name]


@pytest.fixture
def repo(monkeypatch, tmp_path):
    fake = FakeRepo()
    monkeypatch.setattr(script, "_repository", lambda: fake)
    schema = tmp_path / "a.json"
    schema.write_text(json.dumps({"language": "en", "fields": [
        {"name": "old", "type": "string", "description": "Old"}, {"name": "new", "type": "string", "description": "New"}]}))
    fake.schema_arg = f"a.parquet={schema}"
    return fake


def run(repo, *flags):
    return script.main([QID, repo.schema_arg, *flags])


def now(repo, path=FDO):
    return repo.commits[repo.heads["main"]][path]


def described(repo):
    return [f["name"] for f in json.loads(now(repo))["kernel"]["fdo:hasComponent"][0]["tableSchema"]["fields"]]


def times(count, change):
    seen = []
    def hook(repo):
        if len(seen) < count:
            seen.append(1)
            change(repo)
    return hook


def new_record_and_file(repo):
    repo.push({FDO: record(f"newer-{len(repo.commits)}"), DATA: parquet("new")})


def new_file_only(repo):
    repo.push({DATA: parquet("new") if now(repo, DATA) != parquet("new") else parquet("new", "old")})


def test_without_apply_nothing_is_written(repo, capsys):
    assert run(repo) == 0
    assert repo.heads == {"main": "c0"} and repo.uploads == []
    assert '"tableSchema"' in capsys.readouterr().out


def test_apply_adds_only_the_table_schema(repo):
    assert run(repo, "--apply") == 0
    new = json.loads(now(repo))
    assert new["kernel"]["fdo:hasComponent"][0].pop("tableSchema")["fields"][0]["description"] == "Old"
    assert new == json.loads(record())
    assert repo.uploads == [FDO] and list(repo.heads) == ["main"]
    assert run(repo, "--apply") == 0 and repo.uploads == [FDO]


@pytest.mark.parametrize("event", ["read", "merge"])
def test_a_newer_record_is_not_overwritten(repo, event):
    repo.hooks[event] = times(1, new_record_and_file)
    assert run(repo, "--apply") == 0
    assert described(repo) == ["new"] and json.loads(now(repo))["kernel"]["modified"] != "1"
    assert list(repo.heads) == ["main"]


def test_record_and_parquet_are_read_from_the_same_commit(repo):
    repo.hooks["read"] = times(1, new_record_and_file)
    run(repo, "--apply")
    assert repo.reads[0][0] == repo.reads[1][0] == "c0"


def test_a_data_file_replaced_without_its_record_is_noticed(repo):
    repo.hooks["merge"] = times(1, new_file_only)
    assert run(repo, "--apply") == 0
    assert described(repo) == ["new"] and list(repo.heads) == ["main"]


def dirty(repo):
    repo.dirty["main"] = {"x": b""}


@pytest.mark.parametrize("event,change", [("uncommitted", new_record_and_file), ("merge", new_record_and_file),
                                          ("uncommitted", dirty)])
def test_three_failed_attempts_leave_main_unchanged_by_the_script(repo, event, change):
    repo.hooks[event] = change
    assert run(repo, "--apply") == 1
    assert b"tableSchema" not in now(repo) and list(repo.heads) == ["main"]


def test_a_change_between_check_and_merge_every_time_is_reported(repo, capsys):
    repo.hooks["merge"] = new_file_only
    assert run(repo, "--apply") == 1
    assert "does not match" in capsys.readouterr().out and list(repo.heads) == ["main"]


def test_an_unknown_component_is_refused(repo):
    repo.schema_arg = repo.schema_arg.replace("a.parquet=", "b.parquet=")
    with pytest.raises(SystemExit):
        run(repo, "--apply")


def test_a_large_data_file_is_not_downloaded_whole(repo):
    """Only the Parquet footer is needed; TweetsCOV19 is several gigabytes."""
    repo.commits["c0"][DATA] = parquet_large()
    size, read = len(repo.commits["c0"][DATA]), []
    plain = repo.ref

    def ref(commit):
        def obj(path):
            inner = plain(commit).object(path)
            if path != DATA:
                return inner

            class Counting(io.BytesIO):
                def read(self, n=-1):
                    data = super().read(n)
                    read.append(len(data))
                    return data

            return SimpleNamespace(stat=inner.stat,
                                   reader=lambda **kw: Counting(repo.commits[commit][path]))
        return SimpleNamespace(object=obj)

    repo.ref = ref
    assert run(repo) == 0
    assert 0 < sum(read) < size / 10


def parquet_large():
    buf = io.BytesIO()
    pq.write_table(pa.table({"old": [f"row-{i}" for i in range(200_000)]}), buf)
    return buf.getvalue()
