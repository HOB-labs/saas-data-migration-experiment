from __future__ import annotations

import unittest

from data_migration_governance.selection import choose_datasets


class DatasetSelectionTests(unittest.TestCase):
    def test_select_one_dataset(self) -> None:
        output: list[str] = []
        selected = choose_datasets(["alpha", "beta", "gamma", "delta"], input_fn=lambda _: "2", output_fn=output.append)
        self.assertEqual(selected, ["beta"])
        self.assertTrue(any("all — run all 4 datasets" in line for line in output))

    def test_select_all_datasets_explicitly(self) -> None:
        selected = choose_datasets(["alpha", "beta", "gamma", "delta"], input_fn=lambda _: "5", output_fn=lambda _: None)
        self.assertEqual(selected, ["alpha", "beta", "gamma", "delta"])

    def test_invalid_choice_is_reprompted(self) -> None:
        values = iter(["bad", "0", "1"])
        output: list[str] = []
        selected = choose_datasets(["alpha"], input_fn=lambda _: next(values), output_fn=output.append)
        self.assertEqual(selected, ["alpha"])
        self.assertEqual(sum("Enter a number" in line for line in output), 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
