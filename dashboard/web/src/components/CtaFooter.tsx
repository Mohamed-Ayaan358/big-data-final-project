import { useEffect, useRef } from "react";
import { ArrowUpRight } from "lucide-react";
import { REPO_URL, navigate } from "../lib";

// WARNING: this playback ID currently returns HTTP 403 (not authorized) from Mux and must be replaced.
// The page still works: the poster gradient behind the video shows instead.
export const CTA_STREAM_URL = "https://stream.mux.com/8wrHPCX2dC3msyYU9ObwqNdm00u3ViXvOSHUMRYSEe5Q.m3u8";

const CtaFooter = () => {
  const videoRef = useRef<HTMLVideoElement>(null);
  const sectionRef = useRef<HTMLElement>(null);

  useEffect(() => {
    const video = videoRef.current;
    const section = sectionRef.current;
    if (!video || !section) return;
    // Reduced motion: no video at all, the poster gradient behind it stays.
    if (window.matchMedia("(prefers-reduced-motion: reduce)").matches) return;
    let destroy = () => {};
    let cancelled = false;
    // Nothing contacts Mux until the visitor scrolls near this section; hls.js is its own chunk.
    const io = new IntersectionObserver(([entry]) => {
      if (!entry.isIntersecting) return;
      io.disconnect();
      import("hls.js").then(({ default: Hls }) => {
        if (cancelled) return;
        if (Hls.isSupported()) {
          const hls = new Hls();
          // A blocked or failed stream must never leave the section broken: drop the video, keep the gradient.
          hls.on(Hls.Events.ERROR, (_event, data) => {
            if (data.fatal) hls.destroy();
          });
          hls.loadSource(CTA_STREAM_URL);
          hls.attachMedia(video);
          destroy = () => hls.destroy();
        } else if (video.canPlayType("application/vnd.apple.mpegurl")) {
          video.src = CTA_STREAM_URL;
        }
      }).catch(() => undefined);
    }, { rootMargin: "400px" });
    io.observe(section);
    return () => { cancelled = true; io.disconnect(); destroy(); };
  }, []);

  return (
    <section ref={sectionRef} className="relative py-32 px-6 md:px-16 lg:px-24 text-center overflow-hidden">
      <div
        aria-hidden
        className="absolute inset-0 z-0"
        style={{ background: "radial-gradient(70% 60% at 50% 55%, rgba(61,230,161,0.16), rgba(76,141,255,0.08) 45%, #000 80%)" }}
      />
      <video ref={videoRef} autoPlay loop muted playsInline aria-hidden
        className="absolute inset-0 w-full h-full object-cover z-0" />
      <div className="absolute top-0 left-0 right-0 z-[1] pointer-events-none"
        style={{ height: '200px', background: 'linear-gradient(to bottom, black, transparent)' }} />
      <div className="absolute bottom-0 left-0 right-0 z-[1] pointer-events-none"
        style={{ height: '200px', background: 'linear-gradient(to top, black, transparent)' }} />
      <div className="relative z-10">
        <h2 className="text-5xl md:text-6xl lg:text-7xl font-heading italic text-white tracking-tight leading-[0.85] max-w-3xl mx-auto mb-4">
          Catch cross-exchange spreads while they are open.
        </h2>
        <p className="text-white/60 font-body font-light text-sm md:text-base max-w-xl mx-auto mb-8">
          Open the live board to see every matched pair against the $1 payout, or read the pipeline on GitHub. Analysis only: it places no orders.
        </p>
        <div className="flex items-center justify-center gap-6">
          <a href="/app" onClick={(e) => { e.preventDefault(); navigate("/app"); }}
            className="liquid-glass-strong rounded-full px-6 py-3 text-sm font-medium text-white flex items-center gap-2 hover:bg-white/10 transition-all font-body">
            Open the live board
            <ArrowUpRight className="h-5 w-5" />
          </a>
          <a href={REPO_URL} target="_blank" rel="noopener noreferrer"
            className="bg-white text-black rounded-full px-6 py-3 text-sm font-medium flex items-center gap-2 hover:bg-white/90 transition-colors font-body">
            Read the source
            <ArrowUpRight className="h-4 w-4" />
          </a>
        </div>
        <div className="mt-32 pt-8 border-t border-white/10 flex flex-col md:flex-row items-center justify-between gap-4">
          <p className="text-white/40 font-body font-light text-xs">&copy; 2026 The Money Team</p>
          <div className="flex items-center gap-6">
            {[
              { label: "Source", href: REPO_URL },
              { label: "Pipeline README", href: `${REPO_URL}#readme` },
              { label: "Live board", href: "/app" },
            ].map(({ label, href }) => (
              <a key={label} href={href}
                {...(href === "/app" ? { onClick: (e: React.MouseEvent) => { e.preventDefault(); navigate("/app"); } } : { target: "_blank", rel: "noopener noreferrer" })}
                className="text-white/40 hover:text-white/70 font-body font-light text-xs transition-colors">{label}</a>
            ))}
          </div>
        </div>
      </div>
    </section>
  );
};
export default CtaFooter;
