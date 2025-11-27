"""
Unit Tests for CsvAnalyzer Class

Comprehensive tests covering functional programming operations,
stream processing, lambda expressions, and aggregation.
"""

import unittest
import tempfile
import csv
import os
from src.csv_analyzer import CsvAnalyzer


class TestCsvAnalyzer(unittest.TestCase):
    """Test cases for CsvAnalyzer class."""

    def setUp(self):
        """Set up test data."""
        self.test_data = [
            {'name': 'Alice', 'age': '25', 'salary': '50000', 'department': 'Engineering'},
            {'name': 'Bob', 'age': '30', 'salary': '60000', 'department': 'Engineering'},
            {'name': 'Charlie', 'age': '35', 'salary': '70000', 'department': 'Sales'},
            {'name': 'Diana', 'age': '28', 'salary': '55000', 'department': 'Sales'},
            {'name': 'Eve', 'age': '32', 'salary': '65000', 'department': 'Marketing'}
        ]

        # Create temporary CSV file
        self.temp_file = tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False)
        fieldnames = self.test_data[0].keys()

        writer = csv.DictWriter(self.temp_file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(self.test_data)
        self.temp_file.close()

        self.analyzer = CsvAnalyzer(self.temp_file.name)

    def tearDown(self):
        """Clean up temporary files."""
        os.unlink(self.temp_file.name)

    def test_load_data(self):
        """Test loading CSV data."""
        data = self.analyzer.load_data()
        self.assertEqual(len(data), 5)
        self.assertEqual(data[0]['name'], 'Alice')
        self.assertEqual(len(self.analyzer.headers), 4)

    def test_load_data_file_not_found(self):
        """Test loading data from non-existent file."""
        analyzer = CsvAnalyzer('non_existent_file.csv')
        with self.assertRaises(FileNotFoundError):
            analyzer.load_data()

    def test_load_data_empty_file(self):
        """Test loading empty CSV file."""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False) as f:
            f.write('name,age\n')  # Header only, no data
            temp_path = f.name

        try:
            analyzer = CsvAnalyzer(temp_path)
            with self.assertRaises(ValueError):
                analyzer.load_data()
        finally:
            os.unlink(temp_path)

    def test_filter_data(self):
        """Test filtering data with lambda predicate."""
        high_salary = list(self.analyzer.filter_data(lambda row: float(row['salary']) > 60000))
        self.assertEqual(len(high_salary), 2)
        self.assertEqual(high_salary[0]['name'], 'Charlie')

    def test_map_data(self):
        """Test mapping data with lambda function."""
        names = list(self.analyzer.map_data(lambda row: row['name']))
        self.assertEqual(names, ['Alice', 'Bob', 'Charlie', 'Diana', 'Eve'])

        salaries = list(self.analyzer.map_data(lambda row: float(row['salary'])))
        self.assertEqual(salaries, [50000.0, 60000.0, 70000.0, 55000.0, 65000.0])

    def test_aggregate(self):
        """Test aggregation operations."""
        # Sum salaries by department
        dept_totals = self.analyzer.aggregate(
            lambda row: row['department'],
            lambda row: float(row['salary']),
            lambda values: sum(values)
        )

        self.assertAlmostEqual(dept_totals['Engineering'], 110000.0)
        self.assertAlmostEqual(dept_totals['Sales'], 125000.0)
        self.assertAlmostEqual(dept_totals['Marketing'], 65000.0)

    def test_group_and_count(self):
        """Test group and count operations."""
        dept_counts = self.analyzer.group_and_count(lambda row: row['department'])
        self.assertEqual(dept_counts['Engineering'], 2)
        self.assertEqual(dept_counts['Sales'], 2)
        self.assertEqual(dept_counts['Marketing'], 1)

    def test_sort_data(self):
        """Test sorting data."""
        sorted_by_age = self.analyzer.sort_data(lambda row: int(row['age']))
        self.assertEqual(sorted_by_age[0]['name'], 'Alice')
        self.assertEqual(sorted_by_age[-1]['name'], 'Charlie')

        sorted_desc = self.analyzer.sort_data(lambda row: int(row['age']), reverse=True)
        self.assertEqual(sorted_desc[0]['name'], 'Charlie')
        self.assertEqual(sorted_desc[-1]['name'], 'Alice')

    def test_reduce_data(self):
        """Test reduce operations."""
        total_salary = self.analyzer.reduce_data(
            lambda acc, row: acc + float(row['salary']),
            0.0
        )
        self.assertAlmostEqual(total_salary, 300000.0)

        # Count employees
        employee_count = self.analyzer.reduce_data(
            lambda acc, row: acc + 1,
            0
        )
        self.assertEqual(employee_count, 5)

    def test_find_max_by(self):
        """Test finding maximum by criteria."""
        oldest = self.analyzer.find_max_by(lambda row: int(row['age']))
        self.assertEqual(oldest['name'], 'Charlie')
        self.assertEqual(oldest['age'], '35')

    def test_find_min_by(self):
        """Test finding minimum by criteria."""
        youngest = self.analyzer.find_min_by(lambda row: int(row['age']))
        self.assertEqual(youngest['name'], 'Alice')
        self.assertEqual(youngest['age'], '25')

    def test_chain_operations(self):
        """Test chaining multiple operations."""
        # Filter high salaries, map to names, convert to list
        result = list(self.analyzer.chain_operations([
            lambda stream: filter(lambda row: float(row['salary']) > 60000, stream),
            lambda stream: map(lambda row: row['name'], stream)
        ]))

        self.assertEqual(result, ['Charlie', 'Eve'])

    def test_get_statistics(self):
        """Test statistical calculations."""
        salary_stats = self.analyzer.get_statistics('salary')

        self.assertEqual(salary_stats['count'], 5)
        self.assertAlmostEqual(salary_stats['sum'], 300000.0)
        self.assertAlmostEqual(salary_stats['mean'], 60000.0)
        self.assertAlmostEqual(salary_stats['max'], 70000.0)
        self.assertAlmostEqual(salary_stats['min'], 50000.0)

    def test_get_statistics_invalid_column(self):
        """Test statistics with invalid column."""
        with self.assertRaises(ValueError):
            self.analyzer.get_statistics('non_existent_column')

    def test_get_statistics_non_numeric(self):
        """Test statistics with non-numeric data."""
        with self.assertRaises(ValueError):
            self.analyzer.get_statistics('name')

    def test_stream_data(self):
        """Test data streaming."""
        stream = self.analyzer.stream_data()
        data_list = list(stream)
        self.assertEqual(len(data_list), 5)
        self.assertEqual(data_list[0]['name'], 'Alice')

    def test_empty_data_operations(self):
        """Test operations on empty data."""
        # Create empty CSV
        with tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False) as f:
            f.write('name,age,salary\n')
            temp_path = f.name

        try:
            analyzer = CsvAnalyzer(temp_path)
            with self.assertRaises(ValueError):
                analyzer.load_data()
        finally:
            os.unlink(temp_path)


if __name__ == '__main__':
    unittest.main()
