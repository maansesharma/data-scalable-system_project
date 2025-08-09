import streamlit as st
import boto3
import pandas as pd
import os
from decimal import Decimal

# Configure Streamlit page
st.set_page_config(page_title="NYC Taxi Dashboard", layout="wide")
st.title("🚖 NYC Taxi Analytics Dashboard")

# Initialize DynamoDB connection
dynamodb = boto3.resource('dynamodb', region_name=os.environ.get('AWS_REGION', 'us-east-1'))

# Sample data fallback
SAMPLE_DATA = {
    "hour": [0, 1, 2, 3, 4, 5],
    "trip_count": [120, 85, 60, 45, 30, 25],
    "avg_fare": [12.5, 14.2, 15.8, 16.3, 18.0, 20.5],
    "avg_duration": [10.2, 12.5, 15.0, 14.8, 16.2, 18.5]
}

@st.cache_data(ttl=300)  # Cache for 5 minutes
def load_data():
    table = dynamodb.Table('TaxiHourlyStats')
    items = []
    response = table.scan()
    items.extend(response.get('Items', []))
    while 'LastEvaluatedKey' in response:
        response = table.scan(ExclusiveStartKey=response['LastEvaluatedKey'])
        items.extend(response.get('Items', []))

    for item in items:
        for key, value in item.items():
            if isinstance(value, Decimal):
                item[key] = float(value)
    return items

try:
    data = load_data()
    df = pd.DataFrame(data)
except Exception as e:
    print(f"Error connecting to DynamoDB or loading data: {e}")
    st.error(f"❌ DynamoDB Error: {e}")
    st.info("Showing sample data instead")
    df = pd.DataFrame(SAMPLE_DATA)

df = df.sort_values('hour')

# Calculate Trip Count Growth % hour over hour
if 'trip_count' in df.columns:
    df['trip_count_pct_change'] = df['trip_count'].pct_change() * 100
else:
    df['trip_count_pct_change'] = pd.Series(dtype=float)

# --- Dashboard layout ---

col1, col2, col3 = st.columns(3)

with col1:
    st.subheader("Trips by Hour")
    if 'hour' in df.columns and 'trip_count' in df.columns:
        st.bar_chart(df.set_index('hour')['trip_count'])
    else:
        st.write("Trip count data not available.")

with col2:
    st.subheader("Average Fare by Hour")
    if 'hour' in df.columns and 'avg_fare' in df.columns:
        st.line_chart(df.set_index('hour')['avg_fare'])
    else:
        st.write("Fare data not available.")

with col3:
    st.subheader("Trip Count Growth (%) by Hour")
    if 'hour' in df.columns and 'trip_count_pct_change' in df.columns:
        st.bar_chart(df.set_index('hour')['trip_count_pct_change'].fillna(0))
    else:
        st.write("Trip count growth data not available.")

st.subheader("Raw Data")
st.dataframe(df)

# Debug information (can be hidden later)
with st.expander("Connection Details"):
    st.write(f"AWS Region: {os.environ.get('AWS_REGION', 'Not detected')}")
    st.write(f"Data Source: {'DynamoDB' if 'hour' in df.columns else 'Sample Data'}")
