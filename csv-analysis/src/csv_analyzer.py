"""
CSV Analyzer Module

Provides functional programming approach to CSV data analysis using streams,
lambda expressions, and aggregation operations.
"""

import csv
from typing import List, Dict, Any, Callable, Iterator, Optional, Tuple
from functools import reduce
from collections import defaultdict, Counter
import os


class CsvAnalyzer:
    """
    A functional programming approach to CSV data analysis.

    This class provides methods to read CSV data and perform various analytical
    operations using functional programming paradigms including streams, lambda
    expressions, and aggregation operations.
    """

    def __init__(self, file_path: str):
        """
        Initialize the CSV Analyzer with a file path.

        Args:
            file_path: Path to the CSV file to analyze
        """
        self.file_path = file_path
        self._data: Optional[List[Dict[str, Any]]] = None
        self._headers: Optional[List[str]] = None

    def load_data(self) -> List[Dict[str, Any]]:
        """
        Load CSV data into memory as a list of dictionaries.

        Returns:
            List of dictionaries representing CSV rows

        Raises:
            FileNotFoundError: If the CSV file doesn't exist
            ValueError: If the CSV file is empty or malformed
        """
        if not os.path.exists(self.file_path):
            raise FileNotFoundError(f"CSV file not found: {self.file_path}")

        try:
            with open(self.file_path, 'r', encoding='utf-8') as file:
                reader = csv.DictReader(file)
                self._headers = reader.fieldnames

                if not self._headers:
                    raise ValueError("CSV file has no headers or is empty")

                self._data = [row for row in reader]

                if not self._data:
                    raise ValueError("CSV file contains no data rows")

                return self._data
        except Exception as e:
            raise ValueError(f"Error reading CSV file: {str(e)}")

    @property
    def data(self) -> List[Dict[str, Any]]:
        """Get the loaded data, loading it if necessary."""
        if self._data is None:
            self.load_data()
        return self._data

    @property
    def headers(self) -> List[str]:
        """Get the CSV headers, loading data if necessary."""
        if self._headers is None:
            self.load_data()
        return self._headers

    def stream_data(self) -> Iterator[Dict[str, Any]]:
        """
        Create a stream (iterator) of the CSV data.

        Returns:
            Iterator yielding each row as a dictionary
        """
        return iter(self.data)

    def filter_data(self, predicate: Callable[[Dict[str, Any]], bool]) -> Iterator[Dict[str, Any]]:
        """
        Filter data using a lambda predicate function.

        Args:
            predicate: Lambda function that returns True for rows to keep

        Returns:
            Iterator of filtered rows

        Example:
            analyzer.filter_data(lambda row: float(row['final_amount']) > 1000)
        """
        return filter(predicate, self.stream_data())

    def map_data(self, mapper: Callable[[Dict[str, Any]], Any]) -> Iterator[Any]:
        """
        Transform data using a lambda mapper function.

        Args:
            mapper: Lambda function to transform each row

        Returns:
            Iterator of transformed values

        Example:
            analyzer.map_data(lambda row: float(row['final_amount']))
        """
        return map(mapper, self.stream_data())

    def aggregate(self, key_func: Callable[[Dict[str, Any]], Any],
                  value_func: Callable[[Dict[str, Any]], float],
                  agg_func: Callable[[List[float]], float]) -> Dict[Any, float]:
        """
        Perform aggregation operations using functional programming.

        Args:
            key_func: Lambda to extract grouping key
            value_func: Lambda to extract numeric value for aggregation
            agg_func: Aggregation function (sum, max, min, etc.)

        Returns:
            Dictionary with aggregated results

        Example:
            # Sum of sales by region
            analyzer.aggregate(
                lambda row: row['region'],
                lambda row: float(row['final_amount']),
                lambda values: sum(values)
            )
        """
        grouped_data = defaultdict(list)

        # Group data by key
        for row in self.stream_data():
            key = key_func(row)
            value = value_func(row)
            grouped_data[key].append(value)

        # Apply aggregation function to each group
        return {key: agg_func(values) for key, values in grouped_data.items()}

    def group_and_count(self, key_func: Callable[[Dict[str, Any]], Any]) -> Dict[Any, int]:
        """
        Group data and count occurrences using functional approach.

        Args:
            key_func: Lambda to extract grouping key

        Returns:
            Dictionary with counts for each group
        """
        counter = Counter(key_func(row) for row in self.stream_data())
        return dict(counter)

    def sort_data(self, key_func: Callable[[Dict[str, Any]], Any],
                  reverse: bool = False) -> List[Dict[str, Any]]:
        """
        Sort data using a lambda key function.

        Args:
            key_func: Lambda to extract sorting key
            reverse: Sort in descending order if True

        Returns:
            Sorted list of rows
        """
        return sorted(self.data, key=key_func, reverse=reverse)

    def reduce_data(self, reducer: Callable[[Any, Dict[str, Any]], Any],
                    initial_value: Any) -> Any:
        """
        Reduce data using a lambda reducer function.

        Args:
            reducer: Lambda function combining accumulator with each row
            initial_value: Initial value for the accumulator

        Returns:
            Final reduced value

        Example:
            # Calculate total sales
            analyzer.reduce_data(
                lambda acc, row: acc + float(row['final_amount']),
                0.0
            )
        """
        return reduce(reducer, self.stream_data(), initial_value)

    def find_max_by(self, key_func: Callable[[Dict[str, Any]], Any]) -> Optional[Dict[str, Any]]:
        """
        Find the row with maximum value using a lambda key function.

        Args:
            key_func: Lambda to extract comparison key

        Returns:
            Row with maximum value or None if no data
        """
        try:
            return max(self.stream_data(), key=key_func)
        except ValueError:
            return None

    def find_min_by(self, key_func: Callable[[Dict[str, Any]], Any]) -> Optional[Dict[str, Any]]:
        """
        Find the row with minimum value using a lambda key function.

        Args:
            key_func: Lambda to extract comparison key

        Returns:
            Row with minimum value or None if no data
        """
        try:
            return min(self.stream_data(), key=key_func)
        except ValueError:
            return None

    def chain_operations(self, operations: List[Callable[[Iterator[Dict[str, Any]]], Iterator]]) -> Iterator:
        """
        Chain multiple functional operations together.

        Args:
            operations: List of functions to apply in sequence

        Returns:
            Iterator after applying all operations

        Example:
            # Filter high-value sales, map to amounts, convert to list
            analyzer.chain_operations([
                lambda stream: filter(lambda row: float(row['final_amount']) > 1000, stream),
                lambda stream: map(lambda row: float(row['final_amount']), stream)
            ])
        """
        result = self.stream_data()
        for operation in operations:
            result = operation(result)
        return result

    def get_statistics(self, column: str) -> Dict[str, float]:
        """
        Calculate basic statistics for a numeric column using functional programming.

        Args:
            column: Name of the numeric column

        Returns:
            Dictionary with statistical measures

        Raises:
            ValueError: If column doesn't exist or contains non-numeric data
        """
        try:
            values = [float(row[column]) for row in self.stream_data() if row[column]]

            if not values:
                raise ValueError(f"No valid numeric values found in column '{column}'")

            return {
                'count': len(values),
                'sum': sum(values),
                'mean': sum(values) / len(values),
                'max': max(values),
                'min': min(values)
            }
        except KeyError:
            raise ValueError(f"Column '{column}' not found in CSV data")
        except ValueError as e:
            if "could not convert" in str(e):
                raise ValueError(f"Column '{column}' contains non-numeric data")
            raise
