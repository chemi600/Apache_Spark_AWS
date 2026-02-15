import boto3
import pandas as pd
import io

s3 = boto3.client('s3')

bucket_name = 'aws-s3-spark-bda'
key1 = 'comercio360/raul/raw/orders.csv'

response = s3.get_object(Bucket=bucket_name, Key=key1)
csv_content = response['Body'].read()

orders = pd.read_csv(io.BytesIO(csv_content))



key1 = 'comercio360/raul/raw/order_items.csv'

response = s3.get_object(Bucket=bucket_name, Key=key1)
csv_content = response['Body'].read()

order_items = pd.read_csv(io.BytesIO(csv_content))



joined_df = order_items.join(orders, on='order_id', how='inner',lsuffix='left')
#data = joined_df[['order_date','product_id','quantity','unit_price']]
x = joined_df.groupby('order_date',as_index=False).sum('unit_price')
sorted_data = x.sort_values('unit_price',ascending=False)
sorted_data['ranking'] = range(1, len(sorted_data) + 1)
display = sorted_data[['order_date','product_id', 'unit_price', 'quantity', 'ranking']]
print(display.head())


#spark-submit --deploy-mode client --master spark://10.0.0.11:7077 /opt/spark-apps/consulta1.py