#!/usr/bin/env python3
"""
CSV Analysis Demo Application

Demonstrates functional programming concepts through comprehensive CSV data analysis
using streams, lambda expressions, and aggregation operations.
"""

import os
from src.csv_analyzer import CsvAnalyzer
from src.data_aggregator import DataAggregator


def print_header(title: str):
    """Print a formatted header for sections."""
    print(f"\n{'='*60}")
    print(f" {title}")
    print(f"{'='*60}")


def demonstrate_csv_analyzer():
    """Demonstrate CsvAnalyzer functionality."""
    print_header("CSV ANALYZER DEMONSTRATIONS")

    # Load the sales data
    script_dir = os.path.dirname(os.path.abspath(__file__))
    csv_file = os.path.join(script_dir, 'data', 'sales_data.csv')
    analyzer = CsvAnalyzer(csv_file)

    print("Loading sales data...")
    data = analyzer.load_data()
    print(f"Loaded {len(data)} sales records with {len(analyzer.headers)} columns")
    print(f"Columns: {', '.join(analyzer.headers)}")

    # 1. Basic filtering with lambda expressions
    print_header("1. FILTERING OPERATIONS (Lambda Expressions)")

    # Filter high-value sales
    high_value_sales = list(analyzer.filter_data(lambda row: float(row['final_amount']) > 1000))
    print(f"High-value sales (> $1000): {len(high_value_sales)} transactions")

    # Filter by category
    electronics_sales = list(analyzer.filter_data(lambda row: row['category'] == 'Electronics'))
    print(f"Electronics sales: {len(electronics_sales)} transactions")

    # Filter by region
    north_sales = list(analyzer.filter_data(lambda row: row['region'] == 'North'))
    print(f"Northern region sales: {len(north_sales)} transactions")

    # 2. Mapping operations
    print_header("2. MAPPING OPERATIONS (Lambda Transformations)")

    # Extract amounts
    amounts = list(analyzer.map_data(lambda row: float(row['final_amount'])))
    print(f"Total transactions analyzed: {len(amounts)}")
    print(f"Average transaction amount: ${sum(amounts)/len(amounts):.2f}")
    # Extract products
    products = list(analyzer.map_data(lambda row: row['product']))
    unique_products = set(products)
    print(f"Unique products sold: {len(unique_products)}")
    print(f"Product types: {', '.join(sorted(unique_products))}")

    # 3. Aggregation operations
    print_header("3. AGGREGATION OPERATIONS (Functional Grouping)")

    # Total sales by region
    region_sales = analyzer.aggregate(
        lambda row: row['region'],
        lambda row: float(row['final_amount']),
        lambda values: sum(values)
    )
    print("Total Sales by Region:")
    for region, total in sorted(region_sales.items()):
        print(f"  {region:10}: ${total:,.2f}")

    # Average sales by category
    category_avg = analyzer.aggregate(
        lambda row: row['category'],
        lambda row: float(row['final_amount']),
        lambda values: sum(values) / len(values)
    )
    print("\nAverage Sales by Category:")
    for category, avg in sorted(category_avg.items()):
        print(f"  {category:12}: ${avg:,.2f}")

    # 4. Group and count operations
    print_header("4. GROUP AND COUNT OPERATIONS")

    # Count sales by region
    region_counts = analyzer.group_and_count(lambda row: row['region'])
    print("Sales Count by Region:")
    for region, count in sorted(region_counts.items()):
        print(f"  {region:10}: {count} transactions")

    # Count sales by category
    category_counts = analyzer.group_and_count(lambda row: row['category'])
    print("\nSales Count by Category:")
    for category, count in sorted(category_counts.items()):
        print(f"  {category:12}: {count} transactions")

    # 5. Statistical analysis
    print_header("5. STATISTICAL ANALYSIS")

    # Sales amount statistics
    sales_stats = analyzer.get_statistics('final_amount')
    print("Sales Amount Statistics:")
    print(f"  Count:     {sales_stats['count']}")
    print(f"  Sum:       ${sales_stats['sum']:,.2f}")
    print(f"  Mean:      ${sales_stats['mean']:,.2f}")
    print(f"  Min:       ${sales_stats['min']:,.2f}")
    print(f"  Max:       ${sales_stats['max']:,.2f}")

    # Quantity statistics
    quantity_stats = analyzer.get_statistics('quantity')
    print(f"\nQuantity Statistics:")
    print(f"  Average quantity per transaction: {quantity_stats['mean']:.1f}")
    print(f"  Max quantity in single transaction: {quantity_stats['max']}")

    # 6. Find operations
    print_header("6. FIND OPERATIONS (Max/Min with Lambda Keys)")

    # Largest sale
    largest_sale = analyzer.find_max_by(lambda row: float(row['final_amount']))
    print("Largest Sale:")
    print(f"  Sale ID: {largest_sale['sale_id']}")
    print(f"  Amount:  ${float(largest_sale['final_amount']):,.2f}")
    print(f"  Product: {largest_sale['product']}")
    print(f"  Region:  {largest_sale['region']}")

    # Smallest sale
    smallest_sale = analyzer.find_min_by(lambda row: float(row['final_amount']))
    print("\nSmallest Sale:")
    print(f"  Sale ID: {smallest_sale['sale_id']}")
    print(f"  Amount:  ${float(smallest_sale['final_amount']):,.2f}")

    # 7. Reduce operations
    print_header("7. REDUCE OPERATIONS (Functional Accumulation)")

    # Total revenue
    total_revenue = analyzer.reduce_data(
        lambda acc, row: acc + float(row['final_amount']),
        0.0
    )
    print(f"Total Revenue: ${total_revenue:,.2f}")

    # Total discount given
    total_discount = analyzer.reduce_data(
        lambda acc, row: acc + float(row['discount']),
        0.0
    )
    print(f"Total Discounts Given: ${total_discount:,.2f}")

    # Total quantity sold
    total_quantity = analyzer.reduce_data(
        lambda acc, row: acc + int(row['quantity']),
        0
    )
    print(f"Total Quantity Sold: {total_quantity} units")

    return analyzer


def demonstrate_data_aggregator(analyzer):
    """Demonstrate DataAggregator functionality."""
    print_header("DATA AGGREGATOR DEMONSTRATIONS")

    aggregator = DataAggregator(analyzer.data)

    # 1. Multi-level grouping
    print_header("1. MULTI-LEVEL GROUPING")

    # Sales by region and category
    region_category_sales = aggregator.multi_level_groupby(
        ['region', 'category'],
        lambda group: sum(float(row['final_amount']) for row in group)
    )

    print("Sales by Region and Category:")
    for (region, category), total in sorted(region_category_sales.items()):
        print(f"  {region:10} - {category:12}: ${total:,.2f}")

    # 2. Pivot table
    print_header("2. PIVOT TABLE ANALYSIS")

    pivot = aggregator.pivot_table(
        rows=['region'],
        columns='category',
        values='final_amount',
        agg_func=lambda x: sum(x)
    )

    print("Sales Pivot Table (Region vs Category):")
    categories = sorted(set(row['category'] for row in analyzer.data))
    print(f"{'Region':<10} {' | '.join(f'{cat:<12}' for cat in categories)}")
    print("-" * (10 + len(categories) * 14))

    for region in sorted(pivot.keys()):
        values = [f"${pivot[region].get(cat, 0):>10,.0f}" for cat in categories]
        print(f"{region:<10} {' | '.join(values)}")

    # 3. Statistical summary
    print_header("3. STATISTICAL SUMMARY BY REGION")

    region_stats = aggregator.statistical_summary('region', 'final_amount')

    print("Statistical Summary by Region:")
    print("-" * 75)

    for region, stats in sorted(region_stats.items()):
        print(f"{region:<10} | "
              f"${stats['mean']:>10,.0f} | "
              f"${stats['min']:>10,.0f} | "
              f"${stats['max']:>8,.0f}")

    # 4. Top N analysis
    print_header("4. TOP N ANALYSIS")

    top_products_by_region = aggregator.top_n_analysis(
        group_column='region',
        value_column='final_amount',
        n=3,
        sort_descending=True
    )

    print("Top 3 Sales by Region:")
    for region, sales in sorted(top_products_by_region.items()):
        print(f"\n{region} Region:")
        for i, sale in enumerate(sales, 1):
            print(f"  {i}. ${float(sale['final_amount']):>8,.2f} - {sale['product']} ({sale['date']})")

    # 5. Percentile analysis
    print_header("5. PERCENTILE ANALYSIS")

    percentiles = aggregator.percentile_analysis(
        group_column='region',
        value_column='final_amount',
        percentiles=[25, 50, 75, 90]
    )

    print("Sales Percentiles by Region:")
    print("-" * 50)

    for region, perc_data in sorted(percentiles.items()):
        print(f"{region:<10} | "
              f"${perc_data['p25']:>8.0f} | "
              f"${perc_data['p75']:>8.0f}")

    # 6. Correlation analysis
    print_header("6. CORRELATION ANALYSIS")

    # Correlation between quantity and final amount by region
    correlations = aggregator.correlation_analysis(
        x_column='quantity',
        y_column='final_amount',
        group_column='region'
    )

    print("Correlation between Quantity and Sales Amount by Region:")
    for region, corr in sorted(correlations.items()):
        print(f"  {region:10}: {corr:.3f}")

    # 8. Cumulative operations
    print_header("7. CUMULATIVE OPERATIONS")

    cumulative_sales = aggregator.cumulative_operations(
        date_column='date',
        value_column='final_amount',
        operation='sum'
    )

    print("Cumulative Sales Total (last 10 entries):")
    print("-" * 35)

    for row in cumulative_sales[-10:]:
        print(f"{row['date']:<12} | ${row['cumulative_sum']:>12,.2f}")


def main():
    """Main application entry point."""
    print("CSV ANALYSIS APPLICATION")
    print("Demonstrating Functional Programming Concepts")
    print("=" * 60)

    try:
        # Demonstrate CSV Analyzer
        analyzer = demonstrate_csv_analyzer()

        # Demonstrate Data Aggregator
        demonstrate_data_aggregator(analyzer)

        print_header("ANALYSIS COMPLETE")
        print("This application has demonstrated:")
        print("✓ Stream processing with iterators")
        print("✓ Lambda expressions for data transformation")
        print("✓ Functional aggregation and grouping")
        print("✓ Statistical analysis and correlations")
        print("✓ Multi-level data operations")
        print("✓ Cumulative calculations")
        print("\nAll operations performed using functional programming paradigms!")

    except FileNotFoundError:
        print("ERROR: Sales data file not found. Please run the data generator first:")
        print("  python data/generate_sales_data.py")
    except Exception as e:
        print(f"ERROR: {str(e)}")


if __name__ == "__main__":
    main()
