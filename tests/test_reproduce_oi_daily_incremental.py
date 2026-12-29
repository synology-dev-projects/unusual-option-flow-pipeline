from datetime import date
from unittest.mock import MagicMock, patch

from src.scripts.daily_incremental import run_daily_incremental


@patch("src.scripts.daily_incremental.load")
@patch("src.scripts.daily_incremental.transform")
@patch("src.scripts.daily_incremental.extract")
@patch("src.scripts.daily_incremental.load_config")
def test_daily_incremental_syncs_oi_changes_on_zero_new_flow(
    mock_load_config, mock_extract, mock_transform, mock_load
):
    mock_load_config.return_value = MagicMock()
    mock_load.get_latest_recorded_date.return_value = date(2026, 12, 28)
    mock_extract.get_authenticated_flow_session.return_value = MagicMock()
    mock_extract.extract_all_displayed_symbols.return_value = ["SPY"]
    mock_extract.extract_flow_for_symbol.return_value = []
    mock_extract.extract_oi_changes.return_value = [
        {"trade_date": "2026-12-28", "direction": "INCREASE", "symbol": "MSTR", "strike": "62.00", "exp": "12/31/26", "ioi": "844", "daily_pct": "657%", "overall_pct": "821%"}
    ]
    mock_transform.transform_oi_change_records.return_value = MagicMock(empty=False)
    mock_load.run_oi_changes.return_value = 1

    exit_code = run_daily_incremental()

    assert exit_code == 0
    assert mock_extract.extract_oi_changes.call_count == 1, (
        "daily_incremental.py never calls extract_oi_changes()"
    )
    assert mock_load.run_oi_changes.call_count == 1
