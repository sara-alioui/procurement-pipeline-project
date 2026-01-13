"""
Dashboard web simple pour visualiser le pipeline
"""

from flask import Flask, render_template, jsonify
import pandas as pd
from pathlib import Path
import json

app = Flask(__name__)

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/api/stats')
def get_stats():
    # Statistiques du pipeline
    net_demand_files = list(Path('data/processed/net_demand').glob('*.csv'))
    
    total_skus = 0
    total_quantity = 0
    dates_processed = []
    
    for f in net_demand_files:
        df = pd.read_csv(f)
        if len(df) > 0:
            total_skus += len(df)
            total_quantity += df['order_quantity'].sum()
            dates_processed.append(f.stem.split('_')[-1])
    
    supplier_orders = list(Path('data/output/supplier_orders').rglob('*.json'))
    
    return jsonify({
        'total_skus_ordered': total_skus,
        'total_units_ordered': int(total_quantity),
        'dates_processed': len(dates_processed),
        'supplier_orders_generated': len(supplier_orders),
        'dates': sorted(dates_processed)
    })

@app.route('/api/orders/<date>')
def get_orders_by_date(date):
    demand_file = Path(f'data/processed/net_demand/net_demand_{date}.csv')
    if demand_file.exists():
        df = pd.read_csv(demand_file)
        return jsonify(df.to_dict('records'))
    return jsonify([])

if __name__ == '__main__':
    app.run(debug=True, port=5000)