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
        yes: "var(--color-yes)",
        no: "var(--color-no)",
        gap: "var(--color-gap)",
        cost: "var(--color-cost)",
        stale: "var(--color-stale)",
      },
      borderRadius: { sm: "4px", md: "6px", lg: "8px" },
    },
  },
  plugins: [],
} satisfies Config;
