import json
import urllib.request
import boto3
from datetime import datetime

def lambda_handler(event, context):
    url = "https://api.deezer.com/chart/0/tracks?limit=100"
    
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req) as response:
        raw_data = json.loads(response.read())

    client = boto3.client("s3")
    filename = f"deezer_raw_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"

    client.put_object(
        Bucket="spotify-spark-etl-project",
        Key=f"raw_data/to_processed/{filename}",
        Body=json.dumps(raw_data)
    )
