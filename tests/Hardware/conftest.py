"""Require an explicit model and dedicated port for physical recovery tests."""

from tests.Stream.rate_recovery import PROFILES


def pytest_addoption(parser):
    group = parser.getgroup("Morelia USB recovery")
    group.addoption("--morelia-bench", choices=[p.name for p in PROFILES],
                    help="Run the manual USB power-cycle test on this model")
    group.addoption("--morelia-port", help="COM port or d2xx:SERIAL of a dedicated idle pod")
    group.addoption("--morelia-transmitter", help="Exact advertised name for an 8274D transmitter")
    group.addoption("--morelia-baud", type=int, help="Override the model's transport baud rate")
    group.addoption("--morelia-expected-hz", type=int,
                    help="Check this preconfigured rate without issuing a rate change")
    group.addoption("--morelia-rate-sweep", action="store_true",
                    help="Temporarily set an idle 8401HR/HS to 10 and 20 kHz for USB recovery")
