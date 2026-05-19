# Reference Data Design

## Purpose

This document explains the reference data used in the Food Delivery Real-Time Data Platform.

Reference data means relatively stable business data that helps us create meaningful events.

In a food delivery company, examples of reference data include:

- Customers
- Restaurants
- Menu items
- Riders

This data is not the real-time stream itself. Instead, it gives context to real-time events.

For example:

```text
A customer places an order from a restaurant.
A restaurant sells menu items.
A rider delivers an order.
```

To create realistic Kafka events later, we need valid IDs from these reference datasets.

---

## Datasets Generated

The script below generates all reference files:

```text
src/utils/generate_reference_data.py
```

Output folder:

```text
data/reference/
```

Generated files:

```text
customers.csv
restaurants.csv
menu_items.csv
riders.csv
```

---

## 1. Customers

File:

```text
data/reference/customers.csv
```

Purpose:

Customers represent users of the food delivery app.

Important columns:

| Column | Meaning |
|---|---|
| `customer_id` | Unique customer identifier |
| `customer_name` | Customer full name |
| `email` | Customer email address |
| `phone` | Customer phone number |
| `city` | Customer city |
| `area` | Customer area/locality |
| `signup_date` | Date the customer joined |
| `customer_segment` | Customer group such as new, regular, premium, or inactive |

Example use in future events:

```json
{
  "customer_id": "CUST000123",
  "event_type": "order_created"
}
```

---

## 2. Restaurants

File:

```text
data/reference/restaurants.csv
```

Purpose:

Restaurants represent food partners on the platform.

Important columns:

| Column | Meaning |
|---|---|
| `restaurant_id` | Unique restaurant identifier |
| `restaurant_name` | Restaurant name |
| `cuisine_type` | Type of food served |
| `city` | Restaurant city |
| `area` | Restaurant area |
| `rating` | Restaurant rating |
| `average_prep_time_minutes` | Typical preparation time |
| `is_active` | Whether the restaurant is currently active |

Example use in future events:

```json
{
  "restaurant_id": "REST00045",
  "event_type": "restaurant_busy"
}
```

---

## 3. Menu Items

File:

```text
data/reference/menu_items.csv
```

Purpose:

Menu items represent the dishes sold by restaurants.

Important columns:

| Column | Meaning |
|---|---|
| `menu_item_id` | Unique menu item identifier |
| `restaurant_id` | Restaurant that owns the item |
| `item_name` | Menu item name |
| `category` | Food category |
| `price` | Item price |
| `is_available` | Whether the item is available |

Important relationship:

```text
menu_items.restaurant_id → restaurants.restaurant_id
```

This means each menu item belongs to a restaurant.

---

## 4. Riders

File:

```text
data/reference/riders.csv
```

Purpose:

Riders represent delivery partners.

Important columns:

| Column | Meaning |
|---|---|
| `rider_id` | Unique rider identifier |
| `rider_name` | Rider name |
| `vehicle_type` | Bike, scooter, bicycle, or car |
| `city` | Rider city |
| `area` | Rider operating area |
| `status` | available, assigned, on_delivery, or offline |
| `rating` | Rider rating |

---

## Why This Design Is Useful

This design helps us create realistic future streaming events.

For example:

```text
Order event:
customer_id comes from customers.csv
restaurant_id comes from restaurants.csv
menu_item_id comes from menu_items.csv
rider_id comes from riders.csv
```

This makes the project more realistic than generating completely random events.

---

## Expected Record Counts

Default generated sizes:

| Dataset | Approximate Count |
|---|---:|
| Customers | 5,000 |
| Restaurants | 500 |
| Menu Items | 5,000 to 7,500 |
| Riders | 1,000 |

These values can be adjusted in the Python script.
