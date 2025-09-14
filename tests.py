from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import lit
import pytest

def get_product_category_pairs(products_df: DataFrame, 
                              categories_df: DataFrame, 
                              product_category_df: DataFrame) -> DataFrame:
    """
    Возвращает все пары «Имя продукта – Имя категории» и продукты без категорий
    """
    product_category_pairs = (
        product_category_df
        .join(products_df, "product_id", "inner")
        .join(categories_df, "category_id", "inner")
        .select("product_name", "category_name")
    )
    
    products_without_categories = (
        products_df
        .join(product_category_df, "product_id", "left_anti")
        .select("product_name", lit(None).alias("category_name"))
    )
    
    result_df = product_category_pairs.union(products_without_categories)
    return result_df.orderBy("product_name", "category_name")

def create_spark_session():
    """Создание Spark сессии"""
    return SparkSession.builder \
        .appName("Test") \
        .master("local[2]") \
        .getOrCreate()

def create_test_data(spark):
    """Создание тестовых данных"""
    # Схема для продуктов
    product_schema = StructType([
        StructField("product_id", IntegerType(), True),
        StructField("product_name", StringType(), True)
    ])
    
    # Схема для категорий
    category_schema = StructType([
        StructField("category_id", IntegerType(), True),
        StructField("category_name", StringType(), True)
    ])
    
    # Схема для связей
    relation_schema = StructType([
        StructField("product_id", IntegerType(), True),
        StructField("category_id", IntegerType(), True)
    ])
    
    products_data = [
        (1, "Ноутбук"),
        (2, "Мышь"),
        (3, "Клавиатура"),
        (4, "Монитор"),
        (5, "Наушники")
    ]
    
    categories_data = [
        (1, "Электроника"),
        (2, "Компьютерная техника"),
        (3, "Периферия")
    ]
    
    relations_data = [
        (1, 1), (1, 2),
        (2, 3),
        (3, 3),
        (4, 1), (4, 2)
    ]
    
    products_df = spark.createDataFrame(products_data, product_schema)
    categories_df = spark.createDataFrame(categories_data, category_schema)
    relations_df = spark.createDataFrame(relations_data, relation_schema)
    
    return products_df, categories_df, relations_df

def test_basic_functionality():
    """Тест основной функциональности"""
    spark = create_spark_session()
    try:
        products_df, categories_df, relations_df = create_test_data(spark)
        
        result_df = get_product_category_pairs(products_df, categories_df, relations_df)
        result = result_df.collect()
        
        # Проверяем количество записей
        assert result_df.count() == 7  # 6 пар + 1 продукт без категорий
        
        # Проверяем наличие продуктов без категорий
        assert any(row.category_name is None for row in result)
        
        print("test_basic_functionality passed")
        
    finally:
        spark.stop()

def test_empty_relations():
    """Тест с пустыми связями (ИСПРАВЛЕННЫЙ)"""
    spark = create_spark_session()
    try:
        # Схема для пустых данных
        product_schema = StructType([
            StructField("product_id", IntegerType(), True),
            StructField("product_name", StringType(), True)
        ])
        
        category_schema = StructType([
            StructField("category_id", IntegerType(), True),
            StructField("category_name", StringType(), True)
        ])
        
        relation_schema = StructType([
            StructField("product_id", IntegerType(), True),
            StructField("category_id", IntegerType(), True)
        ])
        
        # Данные
        products_data = [(1, "Продукт1"), (2, "Продукт2")]
        categories_data = [(1, "Категория1")]
        
        # Создаем датафреймы
        products_df = spark.createDataFrame(products_data, product_schema)
        categories_df = spark.createDataFrame(categories_data, category_schema)
        
        # Пустой датафрейм связей с явной схемой
        empty_relations_df = spark.createDataFrame([], relation_schema)
        
        result_df = get_product_category_pairs(products_df, categories_df, empty_relations_df)
        result = result_df.collect()
        
        assert result_df.count() == 2
        assert all(row.category_name is None for row in result)
        print("test_empty_relations passed")
        
    finally:
        spark.stop()

def test_column_names():
    """Тест правильности имен колонок"""
    spark = create_spark_session()
    try:
        products_df, categories_df, relations_df = create_test_data(spark)
        
        result_df = get_product_category_pairs(products_df, categories_df, relations_df)
        
        assert set(result_df.columns) == {"product_name", "category_name"}
        print("test_column_names passed")
        
    finally:
        spark.stop()

if __name__ == "__main__":
    # Запуск тестов
    test_basic_functionality()
    test_empty_relations()
    test_column_names()
    print("Все тесты пройдены!")