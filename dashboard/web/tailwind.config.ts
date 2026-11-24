import type { Config } from "tailwindcss";

export default {
  content: ["./index.html", "./src/**/*.{ts,tsx}"],
  theme: {
    extend: {
      fontFamily: {
        heading: ["'Instrument Serif'", "serif"],
        body: ["'Barlow'", "sans-serif"],
      },
      colors: {
        yes: "#ECEDEF",
        no: "#4C8DFF",
        gap: "#3DE6A1",
        cost: "#B4543F",
      },
      borderRadius: { sm: "4px", md: "6px", lg: "8px" },
    },
  },
  plugins: [],
} satisfies Config;
