from unittest.mock import MagicMock, patch

from maintenance import check_table_schemas as check


def catalog(*resources):
    response = MagicMock()
    response.json.return_value = {"result": {"count": 1, "results": [{"name": "q1", "resources": list(resources)}]}}
    return response


def data(name, schema="{}"):
    return {"name": name, "description": "Data file", "table_schema": schema}


def run(*resources):
    with patch.object(check.requests, "get", return_value=catalog(*resources)) as get:
        code = check.main()
    assert get.call_args.kwargs["params"]["fq"] == "groups:type-raw-data"
    return code


def test_described_and_expected_files_pass(capsys):
    assert run(data("a.parquet"), data("nextstrain_rsv_a_metadata.parquet", ""),
               {"name": "fdo.json", "description": "FDO metadata"}) == 0
    assert "nextstrain_rsv_a_metadata.parquet" in capsys.readouterr().out


def test_an_undescribed_file_fails(capsys):
    assert run(data("b.parquet", "")) == 1
    assert "q1/b.parquet" in capsys.readouterr().out
