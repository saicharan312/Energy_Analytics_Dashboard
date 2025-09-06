import React from "react";

export const Card = ({ children }) => {
  return (
    <div className="bg-white rounded-xl shadow-md p-6 w-full max-w-md mx-auto">
      {children}
    </div>
  );
};

export const CardContent = ({ children }) => {
  return <div className="mt-4 text-gray-800">{children}</div>;
};
