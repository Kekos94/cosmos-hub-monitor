import unittest
from unittest.mock import patch

from ibc_collection_budget import collect_with_budget
from send_collection_bilan import message_for


class BudgetTests(unittest.TestCase):
    def test_slow_chain_gets_unused_time_from_later_fast_chains(self):
        now = [0.0]
        remaining = {'hub': 0, 'osmosis': 65, 'noble': 0, 'injective': 0}
        calls = []
        def attempt(chain, budget):
            calls.append((chain, budget))
            spent = min(remaining[chain], budget)
            remaining[chain] -= spent
            now[0] += spent
        with patch('ibc_collection_budget.time.monotonic', side_effect=lambda: now[0]):
            collect_with_budget(list(remaining), attempt, lambda x: remaining[x] > 0,
                                100, 'IBC')
        self.assertEqual(remaining['osmosis'], 0)
        self.assertEqual([x for x, _ in calls], ['hub', 'osmosis', 'noble', 'injective', 'osmosis'])
        self.assertAlmostEqual(calls[-1][1], 100 - 100 / 3)

    def test_budget_expiry_reports_incomplete_instead_of_success(self):
        now = [0.0]
        def attempt(_, budget):
            now[0] += budget
        with patch('ibc_collection_budget.time.monotonic', side_effect=lambda: now[0]):
            with self.assertRaisesRegex(RuntimeError, 'INCOMPLETE.*osmosis'):
                collect_with_budget(['osmosis'], attempt, lambda _: True, 10, 'IBC')

    def test_failed_chain_does_not_prevent_other_chains_from_running(self):
        visited = []
        def attempt(chain, budget):
            visited.append(chain)
            if chain == 'osmosis':
                raise ValueError('bad index')
        with self.assertRaisesRegex(RuntimeError, 'bad index'):
            collect_with_budget(['osmosis', 'noble'], attempt,
                                lambda chain: chain == 'osmosis', 10, 'IBC')
        self.assertEqual(visited, ['osmosis', 'noble'])

    def test_no_progress_cannot_spin_forever(self):
        with patch('ibc_collection_budget.time.monotonic', return_value=0):
            with self.assertRaisesRegex(RuntimeError, 'INCOMPLETE'):
                collect_with_budget(['osmosis'], lambda *args: None, lambda _: True, 10, 'IBC')

    def test_partial_data_cannot_produce_a_success_mail_subject(self):
        run = dict(name='Criterion 1B — Multichain IBC flows',
                   created_at='2026-12-03T08:00:00Z', conclusion='success',
                   html_url='https://github.com/example/run')
        with patch('send_collection_bilan.ibc', return_value=[
                'Entrées : 3/4 chaînes complètes', '  À compléter : osmosis']):
            message = message_for(run, 'test@example.com')
        self.assertIn('Collecte incomplète', message['Subject'])
        self.assertNotIn('Réussite', message['Subject'])
