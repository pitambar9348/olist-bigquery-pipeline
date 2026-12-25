from pathlib import Path
import pandas as pd


def audit_csv_duplicates(folder_path: str, file_col_map: dict) -> dict:
    """Loops through CSV files and checks shape, uniqueness, value counts,

    and duplicate sums for the specified column(s) per file.
    """
    summary = {}

    for csv_file in Path(folder_path).glob("*.csv"):
        if csv_file.name not in file_col_map:
            continue

        cols = file_col_map[csv_file.name]
        # Ensure cols is always a list so single & multi-column checks both work
        col_list = [cols] if isinstance(cols, str) else cols

        df = pd.read_csv(csv_file)

        # Verify columns exist before running checks
        missing = [c for c in col_list if c not in df.columns]
        if missing:
            print(f"[{csv_file.name}] Missing columns: {missing}\n")
            continue

        # Target Series (for single col) or DataFrame (for multi-col)
        target = df[col_list[0]] if len(col_list) == 1 else df[col_list]

        dup_count = df.duplicated(subset=col_list).sum()
        is_unique = dup_count == 0
        nunique = (
            target.nunique() if len(col_list) == 1 else len(target.drop_duplicates())
        )
        val_counts = target.value_counts()

        # Print report for this file
        print(f"=== {csv_file.name} (checking: {col_list}) ===")
        print(f"Shape:           {df.shape}")
        print(f"Distinct values: {nunique}")
        print(f"Is unique:       {is_unique}")
        print(f"Duplicate rows:  {dup_count}")
        print("Top value counts:")
        print(val_counts.head(5), "\n")  # Shows top 5 most frequent

        # Store results if you need them later in code
        summary[csv_file.name] = {
            "shape": df.shape,
            "nunique": nunique,
            "is_unique": is_unique,
            "duplicate_count": dup_count,
            "value_counts": val_counts,
        }

    return summary


folder = "C:/Users/Pitambar Behera/Desktop/kaggle_etl/csvs"


files_to_check = {
    # "olist_customers_dataset.csv": ["customer_unique_id"],  # Available columns: ['customer_id', 'customer_unique_id', 'customer_zip_code_prefix', 'customer_city', 'customer_state']
    # "olist_geolocation_dataset.csv": "geolocation_zip_code_prefix",  # Available columns: ['geolocation_zip_code_prefix', 'geolocation_lat', 'geolocation_lng', 'geolocation_city', 'geolocation_state']
    "olist_order_items_dataset.csv": ["order_id", "order_item_id"],  # Available columns: ['order_id', 'order_item_id', 'product_id', 'seller_id', 'shipping_limit_date', 'price', 'freight_value']
    # "olist_order_payments_dataset.csv": ['order_id', 'payment_sequential'],  # Available columns: ['order_id', 'payment_sequential', 'payment_type', 'payment_installments', 'payment_value']
    # "olist_order_reviews_dataset.csv": "review_id",  # Available columns: ['review_id', 'order_id', 'review_score', 'review_comment_title', 'review_comment_message', 'review_creation_date', 'review_answer_timestamp']
    # "olist_orders_dataset.csv": "order_id",  # Available columns: ['order_id', 'customer_id', 'order_status', 'order_purchase_timestamp', 'order_approved_at', 'order_delivered_carrier_date', 'order_delivered_customer_date', 'order_estimated_delivery_date']
    # "olist_products_dataset.csv": "product_id",  # Available columns: ['product_id', 'product_category_name', 'product_name_lenght', 'product_description_lenght', 'product_photos_qty', 'product_weight_g', 'product_length_cm', 'product_height_cm', 'product_width_cm']
    # "olist_sellers_dataset.csv": "seller_id",  # Available columns: ['seller_id', 'seller_zip_code_prefix', 'seller_city', 'seller_state']
    # "product_category_name_translation.csv": "product_category_name",  # Available columns: ['product_category_name', 'product_category_name_english']
}

results = audit_csv_duplicates(folder, files_to_check)
