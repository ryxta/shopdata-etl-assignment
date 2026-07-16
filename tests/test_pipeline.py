import pandas as pd
import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from pipeline import transform_customers, transform_orders

def test_transform_customers():
    raw_data = pd.DataFrame({
        'customer_id': [1, 1, 2],
        'full_name': ['Alice', 'Alice', 'Bob'],
        'email': ['old@mail.com', None, 'bob@mail.com'],
        'phone': ['+1 (555) 123-4567', '15551234567', 'Ext 444'],
        'signup_date': ['2023-01-01', '2023-02-01', '2023-03-01']
    })
    
    cleaned = transform_customers.fn(raw_data)
    
    assert len(cleaned) == 2
    
    alice = cleaned[cleaned['customer_id'] == 1].iloc[0]
    assert alice['signup_date'] == '2023-02-01'
    assert alice['email'] == 'unknown@domain.com'
    assert alice['phone'] == '15551234567'

def test_transform_orders():
    raw_orders = pd.DataFrame({
        'order_id': [101, 102, 103],
        'order_date': ['2023-05-01', '2023-05-01', '2023-05-01'],
        'total_amount': [100.0, -50.0, 50.0],
        'currency': ['USD', 'EUR', 'GBP']
    })
    
    raw_rates = pd.DataFrame({
        'date': ['2023-05-01'],
        'currency': ['GBP'],
        'rate_to_usd': [1.25]
    })
    
    cleaned = transform_orders.fn(raw_orders, raw_rates)
    
    assert len(cleaned) == 2
    assert 102 not in cleaned['order_id'].values
    
    gbp_order = cleaned[cleaned['order_id'] == 103].iloc[0]
    assert gbp_order['usd_amount'] == 62.5