# Real-Time E-Commerce Lakehouse Pipeline

## Overview

This project implements an end-to-end Data Engineering pipeline using Apache Kafka, PySpark Structured Streaming, Delta Lake, and MySQL.

The pipeline ingests real-time e-commerce events from multiple Kafka producers, processes them through Bronze, Silver, and Gold layers, and loads curated business-ready data into MySQL for analytics and reporting.

---

## Architecture

Kafka Producers
→ Orders
→ Payments
→ Shipments
→ Inventory

Kafka Topics
↓
Bronze Layer (Raw Delta Tables)
↓
Silver Layer (Cleaned Delta Tables)
↓
Gold Layer (Business Aggregations)
↓
Final Gold Dataset
↓
MySQL (fact_ecommerce_sales)

---

## Technology Stack

* Python
* Apache Kafka
* Apache Zookeeper
* PySpark
* Spark Structured Streaming
* Delta Lake
* MySQL
* JDBC
* Git & GitHub

---

## Data Sources

### Orders

* order_id
* customer_id
* product_id
* quantity
* price
* order_timestamp

### Payments

* payment_id
* order_id
* payment_method
* payment_amount
* payment_status

### Shipments

* shipment_id
* order_id
* shipment_status
* delivery_partner

### Inventory

* product_id
* product_name
* available_stock
* warehouse_location

---

## Layers Implemented

### Bronze Layer

Stores raw streaming data from Kafka topics into Delta tables.

### Silver Layer

Performs data cleansing, schema enforcement, and transformations.

### Gold Layer

Creates business-oriented summary tables and curated datasets.

---

## Final Curated Dataset

The final dataset is built using Silver layer joins.

Joined datasets:

* Orders
* Inventory
* Shipments

The resulting fact table contains:

* order_id
* product_id
* customer_id
* customer_name
* quantity
* price
* total_amount
* payment_status
* product_name
* available_stock
* warehouse_location
* shipment_status
* delivery_partner

---

## MySQL Integration

Database:

ecommerce_analytics

Table:

fact_ecommerce_sales

Records Loaded:

110+

Data is loaded into MySQL using Spark JDBC.

---

## Key Features

* Real-time Kafka ingestion
* Bronze-Silver-Gold architecture
* Delta Lake implementation
* Spark Structured Streaming
* Data quality transformations
* JDBC integration
* End-to-end data pipeline
* Scalable lakehouse design

---

## Future Enhancements

* Apache Airflow orchestration
* Azure Data Lake Storage Gen2
* Azure Databricks migration
* Power BI / Tableau dashboards
* CI/CD automation
