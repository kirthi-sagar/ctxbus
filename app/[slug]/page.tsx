import { Content } from "v0-cms/react";
import { notFound } from "next/navigation";
import { cms } from "../../cms";
import { Installer } from "../controls";
type Props = { params: Promise<{ slug: string }> };
export const dynamicParams = false;
export async function generateStaticParams() {
  return (await cms.getEntries("guides")).map(({ slug }) => ({ slug }));
}
export async function generateMetadata({ params }: Props) {
  return (await cms.getEntry("guides", (await params).slug))?.data || {};
}
export default async function Guide({ params }: Props) {
  const { slug } = await params;
  const guide = await cms.getEntry("guides", slug);
  if (!guide) notFound();
  return (
    <article className="guide">
      <small>ctxbus / {slug}</small>
      <h1>{guide.title}</h1>
      <p>{guide.data.description}</p>
      {slug === "install" && <Installer />}
      <div id="verification">
        <Content markdown={guide.body} className="prose" />
      </div>
    </article>
  );
}
