"""
Sales Data Generator

Generates realistic sales data for CSV analysis demonstration.
"""

import csv
import random
from datetime import datetime, timedelta
import os

# Constants for data generation
PRODUCTS = [
    "Laptop", "Mouse", "Keyboard", "Monitor", "Headphones", "Printer",
    "Tablet", "Smartphone", "Router", "Webcam", "External HDD", "USB Drive",
    "Graphics Card", "Motherboard", "RAM", "SSD", "Power Supply", "Case"
]

CATEGORIES = {
    "Laptop": "Electronics",
    "Mouse": "Accessories",
    "Keyboard": "Accessories",
    "Monitor": "Electronics",
    "Headphones": "Audio",
    "Printer": "Office",
    "Tablet": "Electronics",
    "Smartphone": "Electronics",
    "Router": "Networking",
    "Webcam": "Accessories",
    "External HDD": "Storage",
    "USB Drive": "Storage",
    "Graphics Card": "Components",
    "Motherboard": "Components",
    "RAM": "Components",
    "SSD": "Storage",
    "Power Supply": "Components",
    "Case": "Components"
}

REGIONS = ["North", "South", "East", "West", "Central"]
CUSTOMERS = [f"Customer_{i:03d}" for i in range(1, 101)]

def generate_random_date(start_date, end_date):
    """Generate a random date between start_date and end_date."""
    time_between_dates = end_date - start_date
    days_between_dates = time_between_dates.days
    random_number_of_days = random.randrange(days_between_dates)
    return start_date + timedelta(days=random_number_of_days)

def generate_sales_data(num_records=1000):
    """Generate sales data records."""
    start_date = datetime(2023, 1, 1)
    end_date = datetime(2024, 12, 31)

    sales_data = []

    for _ in range(num_records):
        product = random.choice(PRODUCTS)
        category = CATEGORIES[product]

        # Generate realistic pricing based on product type
        base_price = {
            "Electronics": random.uniform(300, 2000),
            "Accessories": random.uniform(20, 150),
            "Audio": random.uniform(50, 300),
            "Office": random.uniform(100, 500),
            "Networking": random.uniform(30, 200),
            "Storage": random.uniform(40, 250),
            "Components": random.uniform(50, 400)
        }[category]

        quantity = random.randint(1, 10)
        unit_price = round(base_price * random.uniform(0.8, 1.2), 2)
        total_amount = round(unit_price * quantity, 2)
        discount = round(random.uniform(0, 0.3) * total_amount, 2) if random.random() < 0.2 else 0.0
        final_amount = round(total_amount - discount, 2)

        record = {
            "sale_id": f"SALE_{_:06d}",
            "date": generate_random_date(start_date, end_date).strftime("%Y-%m-%d"),
            "customer_id": random.choice(CUSTOMERS),
            "product": product,
            "category": category,
            "region": random.choice(REGIONS),
            "quantity": quantity,
            "unit_price": unit_price,
            "total_amount": total_amount,
            "discount": discount,
            "final_amount": final_amount
        }

        sales_data.append(record)

    return sales_data

def save_to_csv(data, filename="sales_data.csv"):
    """Save generated data to CSV file."""
    filepath = os.path.join(os.path.dirname(__file__), filename)

    if not data:
        raise ValueError("No data to save")

    fieldnames = data[0].keys()

    with open(filepath, 'w', newline='', encoding='utf-8') as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(data)

    print(f"Generated {len(data)} sales records and saved to {filepath}")
    return filepath

if __name__ == "__main__":
    # Generate and save sample data
    sales_data = generate_sales_data(1000)
    save_to_csv(sales_data)
