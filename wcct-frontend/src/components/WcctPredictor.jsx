import { useState } from "react";

export default function WcctPredictor() {
  const [form, setForm] = useState({ load_mw: "", phi: "", gradient: "" });
  const [prediction, setPrediction] = useState(null);
  const [loading, setLoading] = useState(false);

  const handleChange = (e) => {
    setForm({ ...form, [e.target.name]: e.target.value });
  };

  const predict = async () => {
    setLoading(true);
    try {
      const response = await fetch(
        "https://wcct-apis-419350231992.us-central1.run.app/predict",
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            instances: [
              {
                load_mw: parseFloat(form.load_mw),
                phi: parseFloat(form.phi),
                gradient: parseFloat(form.gradient),
              },
            ],
          }),
        }
      );
      const data = await response.json();
      setPrediction(data?.predictions?.[0]);
    } catch (error) {
      console.error("Prediction failed:", error);
      setPrediction("Error");
    } finally {
      setLoading(false);
    }
  };

  return (
    <main className="p-8 max-w-lg mx-auto">
      <h1 className="text-2xl font-bold mb-4">WCCT Grid Load Category Predictor</h1>
      <div className="space-y-4">
        <input
          name="load_mw"
          placeholder="Load (MW)"
          value={form.load_mw}
          onChange={handleChange}
          className="w-full px-3 py-2 border border-gray-300 rounded-md focus:outline-none focus:ring-2 focus:ring-blue-500"
        />
        <input
          name="phi"
          placeholder="Phi"
          value={form.phi}
          onChange={handleChange}
          className="w-full px-3 py-2 border border-gray-300 rounded-md focus:outline-none focus:ring-2 focus:ring-blue-500"
        />
        <input
          name="gradient"
          placeholder="Gradient"
          value={form.gradient}
          onChange={handleChange}
          className="w-full px-3 py-2 border border-gray-300 rounded-md focus:outline-none focus:ring-2 focus:ring-blue-500"
        />
        <button
          onClick={predict}
          disabled={loading}
          className="w-full px-4 py-2 bg-blue-500 text-white rounded hover:bg-blue-600 disabled:bg-gray-400 disabled:cursor-not-allowed"
        >
          {loading ? "Predicting..." : "Predict"}
        </button>
        {prediction !== null && (
          <div className="mt-6 bg-white shadow-md rounded-lg border p-4">
            <p className="text-lg">
              Prediction: <strong>{prediction}</strong>
            </p>
          </div>
        )}
      </div>
    </main>
  );
}