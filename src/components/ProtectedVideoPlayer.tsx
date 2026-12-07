import React, { useEffect, useRef, useState } from 'react';
import {
  Play,
  Pause,
  Volume2,
  VolumeX,
  Maximize2,
  Download,
  CheckCircle2,
  FastForward,
  RotateCcw,
} from 'lucide-react';
import { Lecture, SignedStreamSession } from '../types';

interface ProtectedVideoPlayerProps {
  lecture: Lecture;
  courseTitle: string;
  isCompleted: boolean;
  initialWatchedSeconds: number;
  onToggleComplete: () => void;
  onDownloadNotes: () => void;
  onProgressTick: (seconds: number) => void;
}

function parseDurationToSeconds(durationStr: string): number {
  const parts = durationStr.split(':').map((n) => parseInt(n, 10));
  if (parts.length === 2 && !isNaN(parts[0]) && !isNaN(parts[1])) {
    return parts[0] * 60 + parts[1];
  }
  return 2700;
}

function formatSeconds(sec: number): string {
  const s = Math.max(0, Math.floor(sec));
  const mins = Math.floor(s / 60);
  const rem = s % 60;
  return `${String(mins).padStart(2, '0')}:${String(rem).padStart(2, '0')}`;
}

export const ProtectedVideoPlayer: React.FC<ProtectedVideoPlayerProps> = ({
  lecture,
  courseTitle,
  isCompleted,
  initialWatchedSeconds,
  onToggleComplete,
  onDownloadNotes,
  onProgressTick,
}) => {
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const containerRef = useRef<HTMLDivElement | null>(null);

  const totalSeconds = parseDurationToSeconds(lecture.duration);
  const [isPlaying, setIsPlaying] = useState<boolean>(false);
  const [currentTime, setCurrentTime] = useState<number>(
    Math.min(initialWatchedSeconds || 0, totalSeconds - 5)
  );
  const [playbackSpeed, setPlaybackSpeed] = useState<number>(1);
  const [isMuted, setIsMuted] = useState<boolean>(false);
  const [signedSession, setSignedSession] = useState<SignedStreamSession | null>(null);
  const [selectedChapterIdx, setSelectedChapterIdx] = useState<number>(0);

  const chapters = React.useMemo(() => {
    const lines = lecture.noteContentMarkdown
      .split('\n')
      .filter((line) => line.startsWith('## '))
      .map((line) => line.replace(/^##\s*\d*\.?\s*/, '').trim());

    const baseChapters =
      lines.length > 0
        ? lines
        : [
            'Introduction & Core Concept',
            'Step-by-Step Explanation',
            'Practical Examples & Code',
            'Summary & Key Takeaways',
          ];

    return baseChapters.map((label, idx) => ({
      label,
      startSec: Math.floor((idx / baseChapters.length) * totalSeconds),
    }));
  }, [lecture.noteContentMarkdown, totalSeconds]);

  // Fetch signed stream URL from backend proxy (zero Telegram URL leak)
  useEffect(() => {
    let active = true;
    setIsPlaying(false);
    setCurrentTime(Math.min(initialWatchedSeconds || 0, totalSeconds - 5));

    async function requestSignedStream() {
      try {
        const res = await fetch('/api/stream/sign', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            lectureId: lecture.id,
            telegramFileHash: lecture.telegramFileHash,
            telegramMessageId: lecture.telegramMessageId,
          }),
        });
        if (!res.ok) return;
        const data: SignedStreamSession = await res.json();
        if (active) {
          setSignedSession(data);
        }
      } catch {
        // ignore
      }
    }
    requestSignedStream();
    return () => {
      active = false;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [lecture.id, lecture.telegramFileHash, lecture.telegramMessageId, totalSeconds]);

  // Playback timer
  useEffect(() => {
    if (!isPlaying) return;
    const interval = setInterval(() => {
      setCurrentTime((prev) => {
        const next = prev + 1 * playbackSpeed;
        return next >= totalSeconds ? totalSeconds : next;
      });
    }, 1000);
    return () => clearInterval(interval);
  }, [isPlaying, playbackSpeed, totalSeconds]);

  // Notify parent of progress ticks cleanly outside state updater
  useEffect(() => {
    if (!isPlaying) return;
    const floored = Math.floor(currentTime);
    if (floored >= totalSeconds) {
      setIsPlaying(false);
      onProgressTick(totalSeconds);
    } else if (floored > 0 && floored % 5 === 0) {
      onProgressTick(floored);
    }
  }, [currentTime, isPlaying, totalSeconds, onProgressTick]);

  // Sync active chapter index
  useEffect(() => {
    let idx = 0;
    for (let i = 0; i < chapters.length; i++) {
      if (currentTime >= chapters[i].startSec) {
        idx = i;
      }
    }
    setSelectedChapterIdx(idx);
  }, [currentTime, chapters]);

  // Optional speech narration
  useEffect(() => {
    if (typeof window === 'undefined' || !('speechSynthesis' in window)) return;
    if (isPlaying && !isMuted && !signedSession?.hasRealTelegramVideo) {
      window.speechSynthesis.cancel();
      const activeChapter = chapters[selectedChapterIdx]?.label || lecture.title;
      const utterance = new SpeechSynthesisUtterance(
        `${lecture.title}. ${activeChapter}. ${lecture.description}`
      );
      utterance.rate = Math.min(Math.max(playbackSpeed, 0.8), 1.6);
      window.speechSynthesis.speak(utterance);
    } else {
      window.speechSynthesis.cancel();
    }
    return () => {
      if (typeof window !== 'undefined' && 'speechSynthesis' in window) {
        window.speechSynthesis.cancel();
      }
    };
  }, [isPlaying, isMuted, selectedChapterIdx, lecture.id, lecture.title, lecture.description, playbackSpeed, chapters, signedSession]);

  // Clean Lecture Slide Canvas when playing built-in lectures
  useEffect(() => {
    if (signedSession?.hasRealTelegramVideo) return;
    const canvas = canvasRef.current;
    if (!canvas) return;
    const ctx = canvas.getContext('2d');
    if (!ctx) return;

    const w = canvas.width;
    const h = canvas.height;

    ctx.fillStyle = '#0F172A';
    ctx.fillRect(0, 0, w, h);

    // Header
    ctx.fillStyle = '#1E293B';
    ctx.fillRect(0, 0, w, 68);

    ctx.fillStyle = '#38BDF8';
    ctx.font = '600 13px "Plus Jakarta Sans", sans-serif';
    ctx.fillText(courseTitle.toUpperCase().slice(0, 65), 36, 28);

    ctx.fillStyle = '#FFFFFF';
    ctx.font = '700 20px "Outfit", sans-serif';
    ctx.fillText(lecture.title.slice(0, 68), 36, 54);

    // Main Slide Content Card
    ctx.fillStyle = '#1E293B';
    ctx.beginPath();
    ctx.roundRect(36, 96, w - 72, h - 140, 12);
    ctx.fill();

    ctx.fillStyle = '#38BDF8';
    ctx.font = '600 14px "Plus Jakarta Sans", sans-serif';
    ctx.fillText(`TOPIC 0${selectedChapterIdx + 1}`, 64, 136);

    ctx.fillStyle = '#F8FAFC';
    ctx.font = '700 26px "Outfit", sans-serif';
    const activeHeading = chapters[selectedChapterIdx]?.label || lecture.title;
    ctx.fillText(activeHeading.slice(0, 52), 64, 172);

    // Chapter bullets
    chapters.forEach((ch, idx) => {
      const y = 225 + idx * 52;
      const isCurrent = idx === selectedChapterIdx;
      ctx.fillStyle = isCurrent ? 'rgba(56, 189, 248, 0.16)' : 'rgba(15, 23, 42, 0.5)';
      ctx.beginPath();
      ctx.roundRect(64, y - 24, w - 128, 38, 8);
      ctx.fill();

      ctx.fillStyle = isCurrent ? '#38BDF8' : '#94A3B8';
      ctx.font = '600 14px "IBM Plex Mono", monospace';
      ctx.fillText(`0${idx + 1}.`, 82, y);

      ctx.fillStyle = isCurrent ? '#FFFFFF' : '#CBD5E1';
      ctx.font = isCurrent
        ? '600 15px "Plus Jakarta Sans", sans-serif'
        : '400 15px "Plus Jakarta Sans", sans-serif';
      ctx.fillText(ch.label.slice(0, 60), 118, y);
    });
  }, [lecture, courseTitle, chapters, selectedChapterIdx, signedSession]);

  const handleFullscreen = () => {
    if (!containerRef.current) return;
    if (document.fullscreenElement) {
      document.exitFullscreen().catch(() => {});
    } else {
      containerRef.current.requestFullscreen().catch(() => {});
    }
  };

  return (
    <div
      ref={containerRef}
      onContextMenu={(e) => e.preventDefault()}
      className="bg-white border border-slate-200 rounded-2xl overflow-hidden shadow-xs select-none"
    >
      {/* Video Viewport */}
      <div
        className="relative aspect-video w-full bg-slate-950 cursor-pointer"
        onClick={() => {
          if (!signedSession?.hasRealTelegramVideo) {
            setIsPlaying((p) => !p);
          }
        }}
      >
        {signedSession?.hasRealTelegramVideo ? (
          <video
            key={signedSession.streamUrl}
            src={signedSession.streamUrl}
            controls
            controlsList="nodownload"
            disablePictureInPicture
            onContextMenu={(e) => e.preventDefault()}
            onTimeUpdate={(e) => {
              const sec = Math.floor(e.currentTarget.currentTime);
              setCurrentTime(sec);
            }}
            onPlay={() => setIsPlaying(true)}
            onPause={() => setIsPlaying(false)}
            className="w-full h-full object-contain bg-black"
          />
        ) : (
          <canvas
            ref={canvasRef}
            width={960}
            height={540}
            className="w-full h-full object-contain"
          />
        )}

        {!isPlaying && !signedSession?.hasRealTelegramVideo && (
          <div className="absolute inset-0 flex items-center justify-center bg-slate-950/35 backdrop-blur-[1px] transition-opacity">
            <div className="flex flex-col items-center gap-2.5">
              <div className="w-16 h-16 rounded-full bg-blue-600 hover:bg-blue-500 text-white flex items-center justify-center shadow-lg transition-transform hover:scale-105">
                <Play className="w-7 h-7 fill-current ml-0.5" />
              </div>
              <span className="text-xs font-medium text-white bg-slate-900/85 px-3.5 py-1.5 rounded-full">
                Play Video Lecture ({lecture.duration})
              </span>
            </div>
          </div>
        )}
      </div>

      {/* Simple Controls Bar */}
      <div className="p-4 bg-white border-t border-slate-200 space-y-3">
        {!signedSession?.hasRealTelegramVideo && (
          <div className="flex items-center gap-3">
            <span className="text-xs font-mono text-slate-600 tabular-nums w-11">
              {formatSeconds(currentTime)}
            </span>
            <input
              type="range"
              min={0}
              max={totalSeconds}
              value={Math.floor(currentTime)}
              onChange={(e) => setCurrentTime(Number(e.target.value))}
              aria-label="Video timeline"
              className="w-full h-1.5 bg-slate-200 rounded-lg appearance-none cursor-pointer accent-blue-600"
            />
            <span className="text-xs font-mono text-slate-500 tabular-nums w-11 text-right">
              {lecture.duration}
            </span>
          </div>
        )}

        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-2">
            {!signedSession?.hasRealTelegramVideo && (
              <>
                <button
                  type="button"
                  onClick={() => setIsPlaying((p) => !p)}
                  className="px-4 py-2 rounded-lg bg-blue-600 hover:bg-blue-700 text-white font-semibold text-xs flex items-center gap-1.5 transition-colors whitespace-nowrap shrink-0"
                >
                  {isPlaying ? <Pause className="w-4 h-4" /> : <Play className="w-4 h-4" />}
                  {isPlaying ? 'Pause' : 'Play'}
                </button>

                <button
                  type="button"
                  onClick={() => setCurrentTime((t) => Math.max(0, t - 15))}
                  title="Rewind 15s"
                  className="p-2 rounded-lg bg-slate-100 hover:bg-slate-200 text-slate-700 transition-colors"
                >
                  <RotateCcw className="w-4 h-4" />
                </button>

                <button
                  type="button"
                  onClick={() => setCurrentTime((t) => Math.min(totalSeconds, t + 30))}
                  title="Forward 30s"
                  className="p-2 rounded-lg bg-slate-100 hover:bg-slate-200 text-slate-700 transition-colors"
                >
                  <FastForward className="w-4 h-4" />
                </button>

                <button
                  type="button"
                  onClick={() => setIsMuted((m) => !m)}
                  title={isMuted ? 'Unmute' : 'Mute'}
                  className="p-2 rounded-lg bg-slate-100 hover:bg-slate-200 text-slate-700 transition-colors"
                >
                  {isMuted ? (
                    <VolumeX className="w-4 h-4 text-red-500" />
                  ) : (
                    <Volume2 className="w-4 h-4" />
                  )}
                </button>
              </>
            )}

            <div className="flex items-center bg-slate-100 rounded-lg p-0.5">
              {[1, 1.25, 1.5, 2].map((spd) => (
                <button
                  key={spd}
                  type="button"
                  onClick={() => setPlaybackSpeed(spd)}
                  className={`px-2.5 py-1 rounded-md text-xs font-medium tabular-nums transition-colors ${
                    playbackSpeed === spd
                      ? 'bg-white text-blue-600 shadow-2xs font-semibold'
                      : 'text-slate-600 hover:text-slate-900'
                  }`}
                >
                  {spd}x
                </button>
              ))}
            </div>
          </div>

          <div className="flex items-center gap-2">
            <button
              type="button"
              onClick={onDownloadNotes}
              className="px-3.5 py-2 rounded-lg bg-slate-100 hover:bg-slate-200 text-slate-800 text-xs font-semibold flex items-center gap-1.5 transition-colors whitespace-nowrap shrink-0"
            >
              <Download className="w-3.5 h-3.5 text-blue-600" />
              Download Notes ({lecture.notePageCount}p)
            </button>

            <button
              type="button"
              onClick={onToggleComplete}
              className={`px-3.5 py-2 rounded-lg text-xs font-semibold flex items-center gap-1.5 transition-colors whitespace-nowrap shrink-0 ${
                isCompleted
                  ? 'bg-emerald-50 text-emerald-700 border border-emerald-200'
                  : 'bg-slate-100 hover:bg-slate-200 text-slate-700'
              }`}
            >
              <CheckCircle2 className="w-3.5 h-3.5" />
              {isCompleted ? 'Completed' : 'Mark Done'}
            </button>

            <button
              type="button"
              onClick={handleFullscreen}
              title="Fullscreen"
              className="p-2 rounded-lg bg-slate-100 hover:bg-slate-200 text-slate-700 transition-colors"
            >
              <Maximize2 className="w-4 h-4" />
            </button>
          </div>
        </div>
      </div>
    </div>
  );
};
