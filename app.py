from flask import Flask, request, jsonify
from google.cloud import aiplatform
import os

# Set project and location
PROJECT_ID = "gridsync-energy"
REGION = "us-central1"
ENDPOINT_ID = "6829248139535319040"  # Update this with your actual deployed endpoint ID

app = Flask(__name__)

@app.route("/predict", methods=["POST"])
def predict():
    data = request.get_json()
    instances = [data]

    aiplatform.init(project=PROJECT_ID, location=REGION)
    endpoint = aiplatform.Endpoint(endpoint_name=ENDPOINT_ID)

    try:
        prediction = endpoint.predict(instances=instances)
        return jsonify({"predictions": prediction.predictions})
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route("/", methods=["GET"])
def home():
    return "WCCT model prediction API is running!"

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080)
