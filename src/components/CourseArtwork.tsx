import React from 'react';
import { CourseCategory } from '../types';

interface CourseArtworkProps {
  category: CourseCategory;
  slug?: string;
  className?: string;
}

export const CourseArtwork: React.FC<CourseArtworkProps> = ({
  category,
  className = 'w-full h-44',
}) => {
  if (category === 'Data Structures & Algorithms') {
    return (
      <div
        className={`relative overflow-hidden bg-[#0D1526] border-b border-slate-800/80 flex items-center justify-center ${className}`}
      >
        <svg
          viewBox="0 0 400 220"
          className="w-full h-full object-cover"
          aria-label="Data Structures and Algorithms technical diagram"
        >
          <defs>
            <pattern id="dsa-grid" width="24" height="24" patternUnits="userSpaceOnUse">
              <path
                d="M 24 0 L 0 0 0 24"
                fill="none"
                stroke="#1E293B"
                strokeWidth="0.75"
              />
            </pattern>
          </defs>
          <rect width="400" height="220" fill="url(#dsa-grid)" />
          {/* Directed Weighted Graph Edges */}
          <g stroke="#0EA5E9" strokeWidth="1.75" strokeOpacity="0.65">
            <line x1="90" y1="110" x2="175" y2="55" />
            <line x1="90" y1="110" x2="175" y2="165" />
            <line x1="175" y1="55" x2="275" y2="55" />
            <line x1="175" y1="55" x2="275" y2="165" stroke="#F59E0B" strokeWidth="2.2" />
            <line x1="175" y1="165" x2="275" y2="165" />
            <line x1="275" y1="55" x2="340" y2="110" />
            <line x1="275" y1="165" x2="340" y2="110" stroke="#F59E0B" strokeWidth="2.2" />
            <line x1="90" y1="110" x2="175" y2="55" stroke="#F59E0B" strokeWidth="2.2" />
          </g>
          {/* Graph Nodes */}
          {[
            { x: 90, y: 110, label: 'S:0', active: true },
            { x: 175, y: 55, label: 'A:4', active: true },
            { x: 175, y: 165, label: 'B:7', active: false },
            { x: 275, y: 55, label: 'C:9', active: false },
            { x: 275, y: 165, label: 'D:6', active: true },
            { x: 340, y: 110, label: 'T:8', active: true },
          ].map((node, i) => (
            <g key={i} transform={`translate(${node.x}, ${node.y})`}>
              <circle
                r="20"
                fill={node.active ? '#0F172A' : '#0B0F17'}
                stroke={node.active ? '#F59E0B' : '#38BDF8'}
                strokeWidth="2"
              />
              <text
                textAnchor="middle"
                dy="4"
                fill={node.active ? '#FDE68A' : '#bae6fd'}
                fontSize="10"
                fontFamily="IBM Plex Mono, monospace"
                fontWeight="600"
              >
                {node.label}
              </text>
            </g>
          ))}
          <text
            x="16"
            y="202"
            fill="#64748B"
            fontSize="10"
            fontFamily="IBM Plex Mono, monospace"
          >
            O((V + E) log V) · SHORTEST PATH RELAXATION
          </text>
        </svg>
      </div>
    );
  }

  if (category === 'Full-Stack Engineering' || category === 'Cloud & DevOps') {
    return (
      <div
        className={`relative overflow-hidden bg-[#0D1422] border-b border-slate-800/80 flex items-center justify-center ${className}`}
      >
        <svg
          viewBox="0 0 400 220"
          className="w-full h-full object-cover"
          aria-label="Full-Stack and Cloud DevOps architecture diagram"
        >
          <defs>
            <pattern id="cloud-grid" width="20" height="20" patternUnits="userSpaceOnUse">
              <circle cx="2" cy="2" r="1" fill="#1E293B" />
            </pattern>
          </defs>
          <rect width="400" height="220" fill="url(#cloud-grid)" />
          {/* Monorepo Root Node */}
          <rect
            x="30"
            y="78"
            width="96"
            height="64"
            rx="6"
            fill="#0F172A"
            stroke="#38BDF8"
            strokeWidth="1.75"
          />
          <text
            x="78"
            y="105"
            textAnchor="middle"
            fill="#E2E8F0"
            fontSize="10"
            fontFamily="IBM Plex Mono, monospace"
            fontWeight="600"
          >
            GIT MONOREPO
          </text>
          <text
            x="78"
            y="122"
            textAnchor="middle"
            fill="#38BDF8"
            fontSize="9"
            fontFamily="IBM Plex Mono, monospace"
          >
            Single Source
          </text>

          {/* Connecting Arrows */}
          <path
            d="M 126 98 C 165 98, 165 60, 205 60"
            fill="none"
            stroke="#38BDF8"
            strokeWidth="1.75"
          />
          <path
            d="M 126 122 C 165 122, 165 160, 205 160"
            fill="none"
            stroke="#10B981"
            strokeWidth="1.75"
          />

          {/* Student Vercel Deployment */}
          <rect
            x="205"
            y="32"
            width="162"
            height="56"
            rx="6"
            fill="#0F172A"
            stroke="#38BDF8"
            strokeWidth="1.5"
          />
          <text
            x="286"
            y="56"
            textAnchor="middle"
            fill="#F8FAFC"
            fontSize="10"
            fontFamily="IBM Plex Mono, monospace"
            fontWeight="600"
          >
            VERCEL #1: STUDENT
          </text>
          <text
            x="286"
            y="72"
            textAnchor="middle"
            fill="#7DD3FC"
            fontSize="9"
            fontFamily="IBM Plex Mono, monospace"
          >
            VITE_APP_MODE=student
          </text>

          {/* Admin Vercel Deployment */}
          <rect
            x="205"
            y="132"
            width="162"
            height="56"
            rx="6"
            fill="#0F172A"
            stroke="#10B981"
            strokeWidth="1.5"
          />
          <text
            x="286"
            y="156"
            textAnchor="middle"
            fill="#F8FAFC"
            fontSize="10"
            fontFamily="IBM Plex Mono, monospace"
            fontWeight="600"
          >
            VERCEL #2: ADMIN
          </text>
          <text
            x="286"
            y="172"
            textAnchor="middle"
            fill="#6EE7B7"
            fontSize="9"
            fontFamily="IBM Plex Mono, monospace"
          >
            VITE_APP_MODE=admin
          </text>
        </svg>
      </div>
    );
  }

  // Default: System Design & Distributed Backend Architecture
  return (
    <div
      className={`relative overflow-hidden bg-[#0B1220] border-b border-slate-800/80 flex items-center justify-center ${className}`}
    >
      <svg
        viewBox="0 0 400 220"
        className="w-full h-full object-cover"
        aria-label="Distributed System Design architecture diagram"
      >
        <defs>
          <pattern id="sys-grid" width="24" height="24" patternUnits="userSpaceOnUse">
            <path
              d="M 24 0 L 0 0 0 24"
              fill="none"
              stroke="#1E293B"
              strokeWidth="0.75"
            />
          </pattern>
        </defs>
        <rect width="400" height="220" fill="url(#sys-grid)" />
        {/* Consistent Hash Ring Circle */}
        <circle
          cx="115"
          cy="110"
          r="62"
          fill="none"
          stroke="#0284C7"
          strokeWidth="2"
          strokeDasharray="5 3"
        />
        {[0, 72, 144, 216, 288].map((deg, idx) => {
          const rad = (deg * Math.PI) / 180;
          const x = 115 + 62 * Math.cos(rad);
          const y = 110 + 62 * Math.sin(rad);
          return (
            <g key={idx} transform={`translate(${x}, ${y})`}>
              <circle r="9" fill="#0F172A" stroke="#38BDF8" strokeWidth="2" />
              <circle r="3" fill="#38BDF8" />
            </g>
          );
        })}
        <text
          x="115"
          y="113"
          textAnchor="middle"
          fill="#E2E8F0"
          fontSize="9"
          fontFamily="IBM Plex Mono, monospace"
          fontWeight="600"
        >
          SHA-1 RING
        </text>

        {/* Proxy Stream Tunnel */}
        <line x1="185" y1="110" x2="235" y2="110" stroke="#38BDF8" strokeWidth="2" />
        <rect
          x="235"
          y="64"
          width="138"
          height="92"
          rx="6"
          fill="#0F172A"
          stroke="#334155"
          strokeWidth="1.5"
        />
        <text
          x="304"
          y="88"
          textAnchor="middle"
          fill="#38BDF8"
          fontSize="10"
          fontFamily="IBM Plex Mono, monospace"
          fontWeight="600"
        >
          MTPROTO PROXY
        </text>
        <text
          x="304"
          y="108"
          textAnchor="middle"
          fill="#94A3B8"
          fontSize="9"
          fontFamily="IBM Plex Mono, monospace"
        >
          HTTP 206 Byte-Range
        </text>
        <text
          x="304"
          y="126"
          textAnchor="middle"
          fill="#10B981"
          fontSize="9"
          fontFamily="IBM Plex Mono, monospace"
        >
          HMAC Signed Stream
        </text>
        <text
          x="304"
          y="142"
          textAnchor="middle"
          fill="#F59E0B"
          fontSize="8"
          fontFamily="IBM Plex Mono, monospace"
        >
          Zero File_ID Exposure
        </text>
      </svg>
    </div>
  );
};
