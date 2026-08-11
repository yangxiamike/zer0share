from unittest.mock import patch

from click.testing import CliRunner

from zer0share.cli import cli


def test_historical_backfill_cli_uses_fixed_safe_range():
    summary = {
        "start_date": "2009-01-05",
        "end_date": "2013-01-03",
        "trading_days": 973,
        "built_days": 973,
        "skipped_days": 0,
        "counts": {"univ_trade_base": 1},
    }
    with patch("zer0share.cli.build_universes_range", return_value=summary) as build:
        result = CliRunner().invoke(cli, ["build-universe", "--historical-backfill"])

    assert result.exit_code == 0
    kwargs = build.call_args.kwargs
    assert kwargs["start_date"].strftime("%Y%m%d") == "20090105"
    assert kwargs["end_date"].strftime("%Y%m%d") == "20130103"
    assert kwargs["incremental"] is True
    assert kwargs["historical_backfill"] is True


def test_historical_backfill_cli_rejects_range_and_force_options():
    runner = CliRunner()
    for options in (
        ["--start-date", "20090105"],
        ["--end-date", "20130103"],
        ["--date", "20090105"],
        ["--force"],
    ):
        result = runner.invoke(cli, ["build-universe", "--historical-backfill", *options])
        assert result.exit_code != 0
        assert "cannot be combined" in result.output
