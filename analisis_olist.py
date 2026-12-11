from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum
print("INICIANDO ANALISIS DE VENTAS OLIST")
# ETAPA 1. CREAR LA SESION DE SPARK
spark = SparkSession.builder \
.appName("Analisis_Ventas_Olist") \
.master("local[*]") \
.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
print("Sesion de Spark creada correctamente")
# ETAPA 2. DEFINIR LA RUTA DE LOS DATOS
ruta_datos = "file:///home/vboxuser/Tarea3_Ecommerce"
print("Ruta de los datos:", ruta_datos)
# ETAPA 3. CARGAR LOS ARCHIVOS CSV
pedidos = spark.read.csv(ruta_datos + "/olist_orders_dataset.csv", header=True, inferSchema=True)
articulos = spark.read.csv(ruta_datos + "/olist_order_items_dataset.csv", header=True, inferSchema=True)
productos = spark.read.csv(ruta_datos + "/olist_products_dataset.csv", header=True, inferSchema=True)
categorias = spark.read.csv(ruta_datos + "/product_category_name_translation.csv", header=True, inferSchema=True)
print("Archivos CSV cargados correctamente")
# ETAPA 4. MOSTRAR LA CANTIDAD DE REGISTROS POR ARCHIVO
print("\nCANTIDAD DE REGISTROS POR ARCHIVO")
print("Pedidos:", pedidos.count())
print("Articulos:", articulos.count())
print("Productos:", productos.count())
print("Categorias:", categorias.count())
# ETAPA 5. REVISAR LOS ESTADOS DE LOS PEDIDOS
print("\nESTADOS DE LOS PEDIDOS")
pedidos.groupBy("order_status").count().orderBy("order_status").show(truncate=False)
# ETAPA 6. SELECCIONAR LOS PEDIDOS ENTREGADOS
pedidos_entregados = pedidos.filter(col("order_status") == "delivered")
print("\nTOTAL DE PEDIDOS ENTREGADOS:", pedidos_entregados.count())
# ETAPA 7. RELACIONAR PEDIDOS, ARTICULOS Y PRODUCTOS
pedidos_articulos = pedidos_entregados.join(articulos, on="order_id", how="inner")
ventas_productos = pedidos_articulos.join(productos, on="product_id", how="inner")
print("\nREGISTROS DESPUES DE RELACIONAR LAS TABLAS:", ventas_productos.count())
# ETAPA 8. AGREGAR EL NOMBRE DE LA CATEGORIA EN INGLES
ventas_productos = ventas_productos.join(categorias, on="product_category_name", how="left")
print("\nCATEGORIAS EN INGLES AGREGADAS CORRECTAMENTE")
# ETAPA 9. LIMPIAR LOS REGISTROS SIN PRECIO O CATEGORIA
ventas_limpias = ventas_productos.filter(
col("price").isNotNull() &
col("product_category_name_english").isNotNull() &
(col("product_category_name_english") != "")
)
print("\nREGISTROS DESPUES DE LA LIMPIEZA:", ventas_limpias.count())
# ETAPA 10. CALCULAR INGRESOS POR CATEGORIA
print("\nINGRESOS TOTALES POR CATEGORIA")
ingresos_categoria = ventas_limpias.groupBy("product_category_name_english") \
.agg(spark_sum("price").alias("ingresos_totales")) \
.orderBy(col("ingresos_totales").desc())
ingresos_categoria.show(30, truncate=False)
# ETAPA 11. GUARDAR LOS RESULTADOS Y FINALIZAR SPARK
ingresos_categoria.write.mode("overwrite") \
.option("header", "True") \
.csv("file:///home/vboxuser/Tarea3_Ecommerce/resultados_olist.csv")
print("\nRESULTADOS GUARDADOS CORRECTAMENTE")
spark.stop()
print("\nPROCESO FINALIZADO CORRECTAMENTE")
