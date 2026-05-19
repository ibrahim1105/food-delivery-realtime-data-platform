# Milestone 2: Create Reference Data

## Objective

The goal of Milestone 2 is to create realistic reference data for the food delivery platform.

Reference data is the foundation for realistic streaming events.

Before we create Kafka producers, we need valid customers, restaurants, menu items, and riders.

---

## Why We Need Reference Data

Imagine we generate an order event like this:

```json
{
  "order_id": "ORD00001",
  "customer_id": "CUST00025",
  "restaurant_id": "REST00010",
  "rider_id": "RID00077"
}
```

For this event to make sense:

- `CUST00025` should exist in `customers.csv`
- `REST00010` should exist in `restaurants.csv`
- `RID00077` should exist in `riders.csv`

If the IDs do not exist anywhere, the event is meaningless.

That is why we first create master/reference data.

---

## Files Created in This Milestone

```text
src/utils/generate_reference_data.py
docs/reference_data.md
docs/data_dictionary.md
```

Generated CSV outputs:

```text
data/reference/customers.csv
data/reference/restaurants.csv
data/reference/menu_items.csv
data/reference/riders.csv
```

---

## Step 1: Install Required Packages

From the project root, run:

```bash
python3 -m pip install pandas numpy faker
```

If you are using a virtual environment, activate it first.

---

## Step 2: Create the Generator Script

Create this file:

```text
src/utils/generate_reference_data.py
```

The script generates:

- 5,000 customers
- 500 restaurants
- 5,000 to 7,500 menu items
- 1,000 riders

---

## Step 3: Run the Generator

From the project root, run:

```bash
python src/utils/generate_reference_data.py
```

Expected output:

```text
Generating food delivery reference data...
customers.csv created
restaurants.csv created
menu_items.csv created
riders.csv created
Reference data generation completed successfully.
```

---

## Step 4: Check the Output Files

Run:

```bash
ls data/reference
```

Expected files:

```text
customers.csv
restaurants.csv
menu_items.csv
riders.csv
```

---

## Step 5: Preview the Data

Run:

```bash
head data/reference/customers.csv
head data/reference/restaurants.csv
head data/reference/menu_items.csv
head data/reference/riders.csv
```

---

## Step 6: Check File Sizes

Run:

```bash
wc -l data/reference/*.csv
```

Expected approximate output:

```text
5001 customers.csv
501 restaurants.csv
6000+ menu_items.csv
1001 riders.csv
```

The extra 1 row is the CSV header.

---

## Step 7: Git Commit

After confirming files were generated correctly:

```bash
git status
git add .
git commit -m "Add reference data generation for food delivery platform"
```

---

## Learning Outcome

By the end of this milestone, you should understand:

- What reference data means
- Why event streams need valid master data
- How synthetic business data is generated
- How customers, restaurants, menu items, and riders relate to future events
- Why data modelling comes before streaming
