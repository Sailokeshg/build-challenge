# CSV Analysis Application

A comprehensive Python application demonstrating functional programming concepts through CSV data analysis. This project showcases advanced usage of streams, lambda expressions, aggregation operations, and statistical analysis on sales data.

## 🎯 Project Overview

This application implements Assignment 2 requirements by performing data analysis using appropriate APIs on CSV data. It demonstrates proficiency with functional programming paradigms including:

- **Stream operations** for data processing
- **Lambda expressions** for data transformation
- **Data aggregation** and grouping
- **Statistical analysis** and correlations
- **Multi-level grouping** and pivot tables
- **Time-series analysis** with rolling windows

## 📁 Project Structure

```
csv-analysis/
├── src/
│   ├── __init__.py
│   ├── csv_analyzer.py      # Core CSV analysis class
│   └── data_aggregator.py   # Advanced aggregation operations
├── tests/
│   ├── __init__.py
│   ├── test_csv_analyzer.py     # Unit tests for CsvAnalyzer
│   └── test_data_aggregator.py  # Unit tests for DataAggregator
├── data/
│   ├── generate_sales_data.py   # Data generation script
│   └── sales_data.csv          # Generated sales dataset
├── main.py                     # Demo application
├── __init__.py
└── README.md
```

## 🚀 Quick Start

### Prerequisites

- Python 3.8 or higher
- No external dependencies required (uses only standard library)

### Installation & Setup

1. **Clone or navigate to the project directory:**
   ```bash
   cd /Users/sai-lokesh/Desktop/Assessments/csv-analysis
   ```

2. **Generate sample data (optional - data already included):**
   ```bash
   python data/generate_sales_data.py
   ```

3. **Run the demonstration:**
   ```bash
   python main.py
   ```

4. **Run unit tests:**
   ```bash
   python -m unittest tests.test_csv_analyzer
   python -m unittest tests.test_data_aggregator
   ```

## 📊 Sample Data

The application uses a realistic sales dataset with the following columns:

- `sale_id`: Unique transaction identifier
- `date`: Sale date (YYYY-MM-DD format)
- `customer_id`: Customer identifier
- `product`: Product name
- `category`: Product category
- `region`: Sales region
- `quantity`: Quantity sold
- `unit_price`: Price per unit
- `total_amount`: Total before discount
- `discount`: Discount amount
- `final_amount`: Final sale amount

**Dataset Statistics:**
- 1,000 sales transactions
- 18 different products across 7 categories
- 5 sales regions
- Date range: January 2023 - December 2024

## 🔧 Core Classes

### CsvAnalyzer

The primary class for CSV data analysis using functional programming:

```python
from src.csv_analyzer import CsvAnalyzer

analyzer = CsvAnalyzer('data/sales_data.csv')

# Filter operations with lambda expressions
high_value_sales = list(analyzer.filter_data(
    lambda row: float(row['final_amount']) > 1000
))

# Map operations for data transformation
amounts = list(analyzer.map_data(
    lambda row: float(row['final_amount'])
))

# Aggregate operations for grouping and summarizing
sales_by_region = analyzer.aggregate(
    lambda row: row['region'],                    # Group key
    lambda row: float(row['final_amount']),       # Value to aggregate
    lambda values: sum(values)                    # Aggregation function
)

# Statistical analysis
stats = analyzer.get_statistics('final_amount')
```

### DataAggregator

Advanced aggregation operations for complex analysis:

```python
from src.data_aggregator import DataAggregator

aggregator = DataAggregator(analyzer.data)

# Multi-level grouping
region_category_sales = aggregator.multi_level_groupby(
    ['region', 'category'],
    lambda group: sum(float(row['final_amount']) for row in group)
)

# Statistical summaries by group
stats_by_region = aggregator.statistical_summary('region', 'final_amount')

# Correlation analysis
correlations = aggregator.correlation_analysis(
    x_column='quantity',
    y_column='final_amount',
    group_column='region'
)
```

## 📈 Sample Output

```
CSV ANALYSIS APPLICATION
Demonstrating Functional Programming Concepts
============================================================

============================================================
 CSV ANALYZER DEMONSTRATIONS
============================================================
Loading sales data...
Loaded 1000 sales records with 11 columns
Columns: sale_id, date, customer_id, product, category, region, quantity, unit_price, total_amount, discount, final_amount

============================================================
 1. FILTERING OPERATIONS (Lambda Expressions)
============================================================
High-value sales (> $1000): 461 transactions
Electronics sales: 208 transactions
Northern region sales: 196 transactions

============================================================
 2. MAPPING OPERATIONS (Lambda Transformations)
============================================================
Total transactions analyzed: 1000
Average transaction amount: $1923.64
Unique products sold: 18
Product types: Case, External HDD, Graphics Card, Headphones, Keyboard, Laptop, Monitor, Motherboard, Mouse, Power Supply, Printer, RAM, Router, SSD, Smartphone, Tablet, USB Drive, Webcam

============================================================
 3. AGGREGATION OPERATIONS (Functional Grouping)
============================================================
Total Sales by Region:
    North    : $375,683.41
    South    : $383,021.07
    East     : $376,860.34
    West     : $378,222.88
    Central  : $384,137.05

Average Sales by Category:
    Electronics  : $2,463.80
    Accessories  : $  694.08
    Audio        : $1,222.80
    Office       : $1,949.42
    Networking   : $  785.84
    Storage      : $  987.22
    Components   : $1,034.60

============================================================
 4. GROUP AND COUNT OPERATIONS
============================================================
Sales Count by Region:
  Central   : 201 transactions
  East      : 196 transactions
  North     : 196 transactions
  South     : 201 transactions
  West      : 206 transactions

Sales Count by Category:
  Accessories  : 166 transactions
  Audio        :  81 transactions
  Components   : 163 transactions
  Electronics  : 208 transactions
  Networking   :  68 transactions
  Office       :  44 transactions
  Storage      : 270 transactions

============================================================
 5. STATISTICAL ANALYSIS
============================================================
Sales Amount Statistics:
  Count:     1000
  Sum:       $1,897,924.75
  Mean:      $1,897.92
  Min:       $20.80
  Max:       $9,207.48

Quantity Statistics:
  Average quantity per transaction: 5.0
  Max quantity in single transaction: 10

============================================================
 6. FIND OPERATIONS (Max/Min with Lambda Keys)
============================================================
Largest Sale:
  Sale ID: SALE_004806
  Amount:  $9,207.48
  Product: Laptop
  Region:  West

Smallest Sale:
  Sale ID: SALE_007423
  Amount:  $20.80

============================================================
 7. REDUCE OPERATIONS (Functional Accumulation)
============================================================
Total Revenue: $1,897,924.75
Total Discounts Given: $25,791.05
Total Quantity Sold: 5000 units

============================================================
 DATA AGGREGATOR DEMONSTRATIONS
============================================================

============================================================
 1. MULTI-LEVEL GROUPING
============================================================
Sales by Region and Category:
North       Accessories  : $129,508.39
North       Audio        : $73,459.31
North       Components   : $58,287.05
North       Electronics  : $75,466.48
North       Networking   : $18,741.44
North       Office       : $8,612.68
North       Storage      : $11,608.06
[... additional output ...]

============================================================
 2. PIVOT TABLE ANALYSIS
============================================================
Sales Pivot Table (Region vs Category):
Region       Accessories | Audio       | Components  | Electronics | Networking  | Office      | Storage
----------   ------------|-------------|-------------|-------------|-------------|-------------|----------
Central      $135,644.49 | $77,463.75 | $62,260.35 | $68,493.62 | $16,809.33 | $10,949.44 | $12,516.07
East         $132,189.48 | $78,235.12 | $59,735.20 | $69,080.13 | $16,715.37 | $9,264.15  | $11,640.89
North        $129,508.39 | $73,459.31 | $58,287.05 | $75,466.48 | $18,741.44 | $8,612.68  | $11,608.06
South        $135,284.42 | $77,682.62 | $61,307.67 | $73,034.95 | $17,274.96 | $8,756.62  | $9,679.83
West         $137,373.22 | $78,159.20 | $61,409.73 | $71,924.82 | $17,458.90 | $9,417.09  | $2,547.15

[... continues with statistical summaries, correlations, time-series analysis ...]
```

## 🧪 Testing

The project includes comprehensive unit tests covering:

### CsvAnalyzer Tests
- Data loading and validation
- Filtering operations with lambda expressions
- Mapping and transformation operations
- Aggregation and grouping functionality
- Statistical calculations
- Error handling for edge cases

### DataAggregator Tests
- Multi-level grouping operations
- Pivot table generation
- Statistical summaries by group
- Percentile analysis
- Correlation calculations
- Rolling aggregations
- Time-series operations

**Run all tests:**
```bash
python -m unittest discover tests/
```

## 🎯 Functional Programming Concepts Demonstrated

### 1. **Stream Operations**
- Iterator-based data processing
- Lazy evaluation with `filter()`, `map()`, and custom iterators
- Chaining operations for complex data pipelines

### 2. **Lambda Expressions**
- Anonymous functions for data filtering
- Key functions for sorting and finding operations
- Transformation functions for data mapping
- Aggregation predicates for grouping

### 3. **Data Aggregation**
- Custom aggregation functions using `reduce()`
- Group-based calculations with `defaultdict`
- Multi-level grouping with tuple keys
- Statistical aggregations (sum, mean, count, etc.)

### 4. **Advanced Operations**
- **Pivot Tables**: Cross-tabulation of data
- **Rolling Windows**: Time-series analysis
- **Cumulative Operations**: Running totals and statistics
- **Correlation Analysis**: Statistical relationships
- **Percentile Calculations**: Distribution analysis

## 📝 Implementation Notes

### Dataset Design Choices
- **Realistic Sales Data**: Based on actual product categories and pricing
- **Temporal Distribution**: Sales spread across 2 years for time-series analysis
- **Regional Diversity**: 5 regions for geographical analysis
- **Discount Logic**: Realistic discount patterns (20% of transactions have discounts)
- **Quantity Variation**: 1-10 units per transaction for aggregation variety

### Functional Programming Approach
- **Pure Functions**: All transformations are side-effect free
- **Immutability**: Original data never modified
- **Composition**: Operations can be chained together
- **Higher-Order Functions**: Functions that accept other functions as parameters
- **Lazy Evaluation**: Streams processed only when needed

### Error Handling
- File existence validation
- CSV format verification
- Numeric data type checking
- Empty dataset handling
- Invalid operation parameters

## 🤝 Contributing

This project demonstrates functional programming concepts and is designed for educational purposes. For enhancements or modifications:

1. Add new analytical methods to the appropriate classes
2. Include comprehensive unit tests for new functionality
3. Update documentation and examples
4. Ensure all tests pass before submission
