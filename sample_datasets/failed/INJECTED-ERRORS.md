# Injected errors — `failed/stage1_input/`

Each path below is a CSV line number including the header on line 1. The invalid bundle keeps the same headers and 20 data rows per table as the success input.

| File | CSV line | Field | Injected defect | Expected Stage 1 check |
|---|---:|---|---|---|
| `products_materials.csv` | 7 | `unit_price` | Text `ten dollars` instead of a numeric value | Numeric type validation fails |
| `products_materials.csv` | 21 | `product_id` | Duplicates the key from line 20 | Primary-key uniqueness validation fails |
| `orders.csv` | 9 | `order_date` | Impossible date `2026-02-30` | Date validation fails |
| `stock_movements.csv` | 5 | `quantity` | Text `many` instead of an integer | Integer type validation fails |

The CSV-only validator reported all four errors together and returned exit code 1. No actual data values are exposed in the validator's error output.
