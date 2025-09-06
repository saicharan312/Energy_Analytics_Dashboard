import React from "react";
import WcctPredictor from "./components/WcctPredictor"; // Adjust path if needed

function App() {
  return (
    <div className="min-h-screen bg-gray-50 p-8">
      <h1 className="text-2xl font-bold mb-4">WCCT Grid Load Prediction</h1>
      <WcctPredictor />
    </div>
  );
}

export default App;
