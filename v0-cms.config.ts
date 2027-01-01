import { z } from "zod";
import { defineConfig, defineCollection } from "v0-cms/config";
export default defineConfig({
  collections: {
    home: defineCollection({
      label: "Homepage",
      body: false,
      schema: z.object({
        title: z.string(),
        summary: z.string(),
        features: z.array(z.object({ title: z.string(), text: z.string() })),
      }),
    }),
    guides: defineCollection({
      label: "Guides",
      schema: z.object({ title: z.string(), description: z.string() }),
    }),
  },
});
