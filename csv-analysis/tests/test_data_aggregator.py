"""
Unit Tests for DataAggregator Class

Comprehensive tests covering advanced aggregation operations,
multi-level grouping, statistical analysis, and time-series operations.
"""

import unittest
from src.data_aggregator import DataAggregator


class TestDataAggregator(unittest.TestCase):
    """Test cases for DataAggregator class."""

    def setUp(self):
        """Set up test data."""
        self.test_data = [
            {'date': '2023-01-01', 'region': 'North', 'product': 'A', 'sales': '100', 'profit': '20'},
            {'date': '2023-01-02', 'region': 'North', 'product': 'B', 'sales': '150', 'profit': '30'},
            {'date': '2023-01-01', 'region': 'South', 'product': 'A', 'sales': '200', 'profit': '40'},
            {'date': '2023-01-02', 'region': 'South', 'product': 'B', 'sales': '250', 'profit': '50'},
            {'date': '2023-01-03', 'region': 'North', 'product': 'A', 'sales': '120', 'profit': '25'},
            {'date': '2023-01-03', 'region': 'South', 'product': 'B', 'sales': '180', 'profit': '35'},
        ]

        self.aggregator = DataAggregator(self.test_data)

    def test_multi_level_groupby(self):
        """Test multi-level grouping."""
        result = self.aggregator.multi_level_groupby(
            ['region', 'product'],
            lambda group: sum(float(row['sales']) for row in group)
        )

        self.assertAlmostEqual(result[('North', 'A')], 220.0)  # 100 + 120
        self.assertAlmostEqual(result[('North', 'B')], 150.0)
        self.assertAlmostEqual(result[('South', 'A')], 200.0)
        self.assertAlmostEqual(result[('South', 'B')], 430.0)  # 250 + 180

    def test_pivot_table(self):
        """Test pivot table creation."""
        pivot = self.aggregator.pivot_table(
            rows=['region'],
            columns='product',
            values='sales',
            agg_func=lambda x: sum(x)
        )

        self.assertAlmostEqual(pivot['North']['A'], 220.0)
        self.assertAlmostEqual(pivot['North']['B'], 150.0)
        self.assertAlmostEqual(pivot['South']['A'], 200.0)
        self.assertAlmostEqual(pivot['South']['B'], 430.0)

    def test_rolling_aggregation(self):
        """Test rolling window aggregation."""
        rolling = self.aggregator.rolling_aggregation(
            date_column='date',
            value_column='sales',
            window_size=2,
            agg_func=lambda x: sum(x)
        )

        # Check that we have results for each date
        self.assertEqual(len(rolling), 6)

        # First entry should have window size 1
        self.assertEqual(rolling[0]['window_size'], 1)
        self.assertAlmostEqual(rolling[0]['rolling_agg'], 100.0)

        # Second entry should have window size 2
        self.assertEqual(rolling[1]['window_size'], 2)

    def test_statistical_summary(self):
        """Test statistical summary calculations."""
        stats = self.aggregator.statistical_summary('region', 'sales')

        # Check North region statistics
        north_stats = stats['North']
        self.assertEqual(north_stats['count'], 3)
        self.assertAlmostEqual(north_stats['sum'], 370.0)
        self.assertAlmostEqual(north_stats['mean'], 123.333333, places=5)
        self.assertAlmostEqual(north_stats['min'], 100.0)
        self.assertAlmostEqual(north_stats['max'], 150.0)

        # Check South region statistics
        south_stats = stats['South']
        self.assertEqual(south_stats['count'], 3)
        self.assertAlmostEqual(south_stats['sum'], 630.0)

    def test_percentile_analysis(self):
        """Test percentile calculations."""
        percentiles = self.aggregator.percentile_analysis(
            group_column='region',
            value_column='sales',
            percentiles=[25, 50, 75]
        )

        # Check that percentiles are calculated
        self.assertIn('North', percentiles)
        self.assertIn('South', percentiles)

        north_p = percentiles['North']
        self.assertIn('p25', north_p)
        self.assertIn('p50', north_p)
        self.assertIn('p75', north_p)

    def test_correlation_analysis(self):
        """Test correlation analysis."""
        # Add more varied data for better correlation testing
        correlation_data = [
            {'group': 'A', 'x': '1', 'y': '2'},
            {'group': 'A', 'x': '2', 'y': '4'},
            {'group': 'A', 'x': '3', 'y': '6'},
            {'group': 'B', 'x': '1', 'y': '3'},
            {'group': 'B', 'x': '2', 'y': '6'},
            {'group': 'B', 'x': '3', 'y': '9'},
        ]

        corr_aggregator = DataAggregator(correlation_data)

        # Test grouped correlation
        grouped_corr = corr_aggregator.correlation_analysis(
            x_column='x',
            y_column='y',
            group_column='group'
        )

        # Should have perfect correlation (1.0) for both groups
        self.assertAlmostEqual(grouped_corr['A'], 1.0, places=5)
        self.assertAlmostEqual(grouped_corr['B'], 1.0, places=5)

        # Test overall correlation (should be less than 1.0 due to mixed groups)
        overall_corr = corr_aggregator.correlation_analysis(
            x_column='x',
            y_column='y'
        )

        self.assertGreater(overall_corr['overall'], 0.8)  # Should be high but not perfect

    def test_top_n_analysis(self):
        """Test top N analysis."""
        top_sales = self.aggregator.top_n_analysis(
            group_column='region',
            value_column='sales',
            n=2,
            sort_descending=True
        )

        # North should have 2 top sales records
        self.assertEqual(len(top_sales['North']), 2)
        # First should be highest sales for North
        self.assertEqual(top_sales['North'][0]['sales'], '150')

        # South should have 2 top sales records
        self.assertEqual(len(top_sales['South']), 2)
        self.assertEqual(top_sales['South'][0]['sales'], '250')

    def test_cumulative_operations(self):
        """Test cumulative operations."""
        cumulative = self.aggregator.cumulative_operations(
            date_column='date',
            value_column='sales',
            operation='sum'
        )

        self.assertEqual(len(cumulative), 6)

        # Check that cumulative sums are increasing
        prev_sum = 0
        for row in cumulative:
            current_sum = row['cumulative_sum']
            self.assertGreaterEqual(current_sum, prev_sum)
            prev_sum = current_sum

    def test_cumulative_operations_mean(self):
        """Test cumulative mean operation."""
        cumulative = self.aggregator.cumulative_operations(
            date_column='date',
            value_column='sales',
            operation='mean'
        )

        self.assertEqual(len(cumulative), 6)

        # First cumulative mean should equal first value
        self.assertAlmostEqual(cumulative[0]['cumulative_mean'], 100.0)

    def test_cumulative_operations_invalid(self):
        """Test invalid cumulative operation."""
        with self.assertRaises(ValueError):
            self.aggregator.cumulative_operations(
                date_column='date',
                value_column='sales',
                operation='invalid'
            )

    def test_empty_data_handling(self):
        """Test handling of empty data."""
        empty_aggregator = DataAggregator([])

        # These should return empty results without errors
        result = empty_aggregator.multi_level_groupby(['region'], lambda x: sum([]))
        self.assertEqual(result, {})

        stats = empty_aggregator.statistical_summary('region', 'sales')
        self.assertEqual(stats, {})

    def test_single_row_operations(self):
        """Test operations with single row of data."""
        single_row_data = [{'region': 'North', 'sales': '100'}]
        single_aggregator = DataAggregator(single_row_data)

        stats = single_aggregator.statistical_summary('region', 'sales')
        self.assertEqual(stats['North']['count'], 1)
        self.assertAlmostEqual(stats['North']['sum'], 100.0)
        self.assertAlmostEqual(stats['North']['std_dev'], 0.0)  # Single value has no std dev


if __name__ == '__main__':
    unittest.main()
