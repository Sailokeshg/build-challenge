"""
Data Aggregator Module

Specialized aggregation operations for CSV data analysis using functional
programming concepts and stream processing.
"""

from typing import List, Dict, Any, Callable, Tuple, Iterator
from collections import defaultdict
from functools import reduce
import statistics
from datetime import datetime


class DataAggregator:
    """
    Specialized data aggregation class using functional programming paradigms.

    Provides advanced aggregation operations including multi-level grouping,
    statistical calculations, and time-series analysis.
    """

    def __init__(self, data: List[Dict[str, Any]]):
        """
        Initialize with CSV data.

        Args:
            data: List of dictionaries representing CSV rows
        """
        self.data = data

    def multi_level_groupby(self, group_keys: List[str],
                           agg_func: Callable[[List[Dict[str, Any]]], Any]) -> Dict[Tuple, Any]:
        """
        Perform multi-level grouping and aggregation.

        Args:
            group_keys: List of column names to group by
            agg_func: Function to aggregate each group

        Returns:
            Dictionary with tuple keys representing grouped results

        Example:
            aggregator.multi_level_groupby(
                ['region', 'category'],
                lambda group: sum(float(row['final_amount']) for row in group)
            )
        """
        grouped_data = defaultdict(list)

        for row in self.data:
            # Create tuple key from multiple group columns
            key = tuple(row[key] for key in group_keys)
            grouped_data[key].append(row)

        return {key: agg_func(group) for key, group in grouped_data.items()}

    def pivot_table(self, rows: List[str], columns: str,
                   values: str, agg_func: Callable[[List[float]], float]) -> Dict[Any, Dict[Any, float]]:
        """
        Create a pivot table using functional aggregation.

        Args:
            rows: Column names for row groupings
            columns: Column name for column groupings
            values: Column name for values to aggregate
            agg_func: Aggregation function

        Returns:
            Nested dictionary representing pivot table
        """
        pivot_data = defaultdict(lambda: defaultdict(list))

        for row_data in self.data:
            row_key = tuple(row_data[r] for r in rows) if len(rows) > 1 else row_data[rows[0]]
            col_key = row_data[columns]
            value = float(row_data[values])
            pivot_data[row_key][col_key].append(value)

        # Apply aggregation
        result = {}
        for row_key, col_data in pivot_data.items():
            result[row_key] = {col_key: agg_func(values) for col_key, values in col_data.items()}

        return dict(result)

    def rolling_aggregation(self, date_column: str, value_column: str,
                          window_size: int, agg_func: Callable[[List[float]], float]) -> List[Dict[str, Any]]:
        """
        Perform rolling window aggregation on time-series data.

        Args:
            date_column: Name of date column
            value_column: Name of value column
            window_size: Size of rolling window
            agg_func: Aggregation function

        Returns:
            List of dictionaries with rolling aggregations
        """
        # Sort data by date
        sorted_data = sorted(self.data, key=lambda x: datetime.strptime(x[date_column], '%Y-%m-%d'))

        results = []
        for i in range(len(sorted_data)):
            window_start = max(0, i - window_size + 1)
            window_data = [float(row[value_column]) for row in sorted_data[window_start:i+1]]

            result = {
                'date': sorted_data[i][date_column],
                'value': float(sorted_data[i][value_column]),
                'rolling_agg': agg_func(window_data),
                'window_size': len(window_data)
            }
            results.append(result)

        return results

    def statistical_summary(self, group_column: str, value_column: str) -> Dict[Any, Dict[str, float]]:
        """
        Calculate comprehensive statistical summary for grouped data.

        Args:
            group_column: Column to group by
            value_column: Column with numeric values

        Returns:
            Dictionary with statistical summaries for each group
        """
        grouped_values = defaultdict(list)

        for row in self.data:
            if row[value_column]:  # Skip empty values
                group = row[group_column]
                grouped_values[group].append(float(row[value_column]))

        summary = {}
        for group, values in grouped_values.items():
            if values:  # Only calculate stats if we have values
                summary[group] = {
                    'count': len(values),
                    'sum': sum(values),
                    'mean': statistics.mean(values),
                    'median': statistics.median(values),
                    'std_dev': statistics.stdev(values) if len(values) > 1 else 0.0,
                    'min': min(values),
                    'max': max(values),
                    'range': max(values) - min(values)
                }

        return dict(summary)

    def percentile_analysis(self, group_column: str, value_column: str,
                          percentiles: List[float] = None) -> Dict[Any, Dict[str, float]]:
        """
        Calculate percentile analysis for grouped data.

        Args:
            group_column: Column to group by
            value_column: Column with numeric values
            percentiles: List of percentiles to calculate (0-100)

        Returns:
            Dictionary with percentile data for each group
        """
        if percentiles is None:
            percentiles = [25, 50, 75, 90, 95]

        grouped_values = defaultdict(list)

        for row in self.data:
            if row[value_column]:
                group = row[group_column]
                grouped_values[group].append(float(row[value_column]))

        results = {}
        for group, values in grouped_values.items():
            if values:
                sorted_values = sorted(values)
                group_percentiles = {}

                for p in percentiles:
                    # Calculate percentile using linear interpolation
                    k = (len(sorted_values) - 1) * (p / 100)
                    f = int(k)
                    c = k - f

                    if f + 1 < len(sorted_values):
                        percentile_value = sorted_values[f] + c * (sorted_values[f + 1] - sorted_values[f])
                    else:
                        percentile_value = sorted_values[f]

                    group_percentiles[f'p{p}'] = percentile_value

                results[group] = group_percentiles

        return results

    def correlation_analysis(self, x_column: str, y_column: str,
                           group_column: str = None) -> Dict[Any, float]:
        """
        Calculate correlation coefficients for grouped or overall data.

        Args:
            x_column: First numeric column
            y_column: Second numeric column
            group_column: Optional column to group by

        Returns:
            Dictionary with correlation coefficients
        """
        def calculate_correlation(x_values: List[float], y_values: List[float]) -> float:
            """Calculate Pearson correlation coefficient."""
            if len(x_values) != len(y_values) or len(x_values) < 2:
                return 0.0

            try:
                return statistics.correlation(x_values, y_values)
            except statistics.StatisticsError:
                return 0.0

        if group_column:
            grouped_data = defaultdict(lambda: {'x': [], 'y': []})

            for row in self.data:
                if row[x_column] and row[y_column]:
                    group = row[group_column]
                    grouped_data[group]['x'].append(float(row[x_column]))
                    grouped_data[group]['y'].append(float(row[y_column]))

            correlations = {}
            for group, data in grouped_data.items():
                corr = calculate_correlation(data['x'], data['y'])
                correlations[group] = corr

            return correlations
        else:
            # Overall correlation
            x_values = [float(row[x_column]) for row in self.data if row[x_column] and row[y_column]]
            y_values = [float(row[y_column]) for row in self.data if row[x_column] and row[y_column]]

            return {'overall': calculate_correlation(x_values, y_values)}

    def top_n_analysis(self, group_column: str, value_column: str,
                      n: int = 5, sort_descending: bool = True) -> Dict[Any, List[Dict[str, Any]]]:
        """
        Find top N items within each group.

        Args:
            group_column: Column to group by
            value_column: Column to sort by
            n: Number of top items to return
            sort_descending: Sort in descending order if True

        Returns:
            Dictionary with top N items for each group
        """
        grouped_data = defaultdict(list)

        for row in self.data:
            group = row[group_column]
            grouped_data[group].append(row)

        results = {}
        for group, rows in grouped_data.items():
            # Sort rows by value column
            sorted_rows = sorted(rows,
                               key=lambda x: float(x[value_column]) if x[value_column] else 0,
                               reverse=sort_descending)
            results[group] = sorted_rows[:n]

        return dict(results)

    def cumulative_operations(self, date_column: str, value_column: str,
                            operation: str = 'sum') -> List[Dict[str, Any]]:
        """
        Perform cumulative operations over time-ordered data.

        Args:
            date_column: Column containing dates
            value_column: Column with values for cumulative operation
            operation: Type of cumulative operation ('sum', 'mean', 'max', 'min')

        Returns:
            List with cumulative results
        """
        # Sort data by date
        sorted_data = sorted(self.data, key=lambda x: datetime.strptime(x[date_column], '%Y-%m-%d'))

        results = []
        cumulative_values = []

        for row in sorted_data:
            value = float(row[value_column]) if row[value_column] else 0.0
            cumulative_values.append(value)

            if operation == 'sum':
                cumulative_result = sum(cumulative_values)
            elif operation == 'mean':
                cumulative_result = statistics.mean(cumulative_values)
            elif operation == 'max':
                cumulative_result = max(cumulative_values)
            elif operation == 'min':
                cumulative_result = min(cumulative_values)
            else:
                raise ValueError(f"Unsupported cumulative operation: {operation}")

            result_row = row.copy()
            result_row[f'cumulative_{operation}'] = cumulative_result
            results.append(result_row)

        return results
