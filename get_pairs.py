from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, lit
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
import pytest


def get_product_category_pairs(products_df: DataFrame, 
                              categories_df: DataFrame, 
                              product_category_df: DataFrame) -> DataFrame:
    """
    Возвращает все пары «Имя продукта – Имя категории» и продукты без категорий
    
    Args:
        products_df: Датафрейм с продуктами (должен содержать колонки 'product_id', 'product_name')
        categories_df: Датафрейм с категориями (должен содержать колонки 'category_id', 'category_name')
        product_category_df: Датафрейм связей (должен содержать колонки 'product_id', 'category_id')
    
    Returns:
        DataFrame с колонками: 'product_name', 'category_name'
    """
    # Получаем все пары продукт-категория
    product_category_pairs = (
        product_category_df
        .join(products_df, "product_id", "inner")
        .join(categories_df, "category_id", "inner")
        .select("product_name", "category_name")
    )
    
    # Находим продукты без категорий
    products_without_categories = (
        products_df
        .join(product_category_df, "product_id", "left_anti")
        .select("product_name", lit(None).alias("category_name")) # Выбор столбцов с заполнением пропусков
    )
    
    # Объединяем результаты
    result_df = product_category_pairs.union(products_without_categories)
    
    return result_df.orderBy("product_name", "category_name")