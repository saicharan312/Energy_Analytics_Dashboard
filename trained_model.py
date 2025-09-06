from google.cloud import aiplatform

def train_and_predict():
    aiplatform.init(project="gridsync-energy", location="us-central1")
    model = aiplatform.Model(model_name="wcct-rf-model-")
    response = model.predict([{"phi": 0.85, "gradient": 0.15, "region": "SE"}])
    print("Prediction:", response)

if __name__ == "__main__":
    train_and_predict()