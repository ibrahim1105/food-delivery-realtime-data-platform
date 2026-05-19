# Data Dictionary

## customers.csv

| Column | Data Type | Description |
|---|---|---|
| `customer_id` | string | Unique customer identifier |
| `customer_name` | string | Full name of the customer |
| `email` | string | Customer email address |
| `phone` | string | Customer phone number |
| `city` | string | Customer city |
| `area` | string | Customer area/locality |
| `signup_date` | date | Date when customer joined the platform |
| `customer_segment` | string | Customer group: new, regular, premium, inactive |

---

## restaurants.csv

| Column | Data Type | Description |
|---|---|---|
| `restaurant_id` | string | Unique restaurant identifier |
| `restaurant_name` | string | Restaurant name |
| `cuisine_type` | string | Cuisine served by the restaurant |
| `city` | string | Restaurant city |
| `area` | string | Restaurant area/locality |
| `rating` | decimal | Restaurant rating between 3.0 and 5.0 |
| `average_prep_time_minutes` | integer | Average preparation time in minutes |
| `is_active` | boolean | Whether the restaurant is active |

---

## menu_items.csv

| Column | Data Type | Description |
|---|---|---|
| `menu_item_id` | string | Unique menu item identifier |
| `restaurant_id` | string | Restaurant identifier |
| `item_name` | string | Menu item name |
| `category` | string | Menu item category |
| `price` | decimal | Item price |
| `is_available` | boolean | Whether the item is currently available |

---

## riders.csv

| Column | Data Type | Description |
|---|---|---|
| `rider_id` | string | Unique rider identifier |
| `rider_name` | string | Rider name |
| `vehicle_type` | string | Vehicle used for delivery |
| `city` | string | Rider city |
| `area` | string | Rider operating area |
| `status` | string | Rider status |
| `rating` | decimal | Rider rating between 3.0 and 5.0 |

---

## Key Relationships

```text
menu_items.restaurant_id → restaurants.restaurant_id
```

Future event relationships:

```text
order_events.customer_id → customers.customer_id
order_events.restaurant_id → restaurants.restaurant_id
order_events.rider_id → riders.rider_id
payment_events.order_id → order_events.order_id
customer_app_events.customer_id → customers.customer_id
customer_app_events.restaurant_id → restaurants.restaurant_id
customer_app_events.menu_item_id → menu_items.menu_item_id
rider_location_events.rider_id → riders.rider_id
```
