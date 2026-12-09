import unittest

from tmerge.harness.spend_limit import FundingLimit, SpendLimit


class SpendLimitTests(unittest.TestCase):
    def test_outstanding_requests_count_against_limit(self):
        spend = SpendLimit(1)
        first = spend.reserve(.6)
        with self.assertRaises(FundingLimit):
            spend.reserve(.5)
        spend.settle(first, .2)
        second = spend.reserve(.7)
        spend.settle(second, .5)
        self.assertEqual(spend.status()["spend_usd"], .7)
        self.assertEqual(spend.status()["unsettled_reservations_usd"], 0)

    def test_unknown_usage_keeps_reservation(self):
        spend = SpendLimit(1)
        first = spend.reserve(.6)
        spend.settle(first, None)
        with self.assertRaises(FundingLimit):
            spend.reserve(.5)

    def test_provider_usage_above_reservation_fences_later_calls(self):
        spend = SpendLimit(1)
        first = spend.reserve(.2)
        spend.settle(first, .3)
        with self.assertRaises(FundingLimit):
            spend.reserve(.1)
