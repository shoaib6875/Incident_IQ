import type { Config } from "tailwindcss";

const config: Config = {
  content: ["./app/**/*.{js,ts,jsx,tsx,mdx}"],
  theme: {
    extend: {
      colors: {
        ink: "#0b1118",
        panel: "#111a23",
        line: "#23313c",
        mint: "#6fe0b5"
      }
    }
  },
  plugins: []
};

export default config;
