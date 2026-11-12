from rideshare_emissions.scenario import _factor_for_ev_share


def test_electrification_monotonically_reduces_factor():
    factors = {"gasoline": 400.0, "hybrid": 250.0, "ev": 100.0}
    mix = {"gasoline": 0.8, "hybrid": 0.15, "ev": 0.05}
    assert _factor_for_ev_share(0.8, factors, mix) < _factor_for_ev_share(0.2, factors, mix)


def test_full_ev_uses_ev_factor():
    factors = {"gasoline": 400.0, "hybrid": 250.0, "ev": 100.0}
    mix = {"gasoline": 0.8, "hybrid": 0.15, "ev": 0.05}
    assert _factor_for_ev_share(1.0, factors, mix) == 100.0

