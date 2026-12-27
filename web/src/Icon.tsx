const D = {
  bo: <path d="M6 6l12 12M18 6L6 18" />,
  video: <path d="M8 5.5v13l10.5-6.5z" fill="currentColor" stroke="none" />,
  nhieu: (
    <>
      <rect x="4" y="8" width="12" height="12" rx="2.5" fill="currentColor" stroke="none" />
      <path d="M9 4.8h8.2a2 2 0 0 1 2 2V15" />
    </>
  ),
  ly: <path d="M6 3.5h12l-1.6 15.2a2 2 0 0 1-2 1.8H9.6a2 2 0 0 1-2-1.8zM6.8 11h10.4" />,
  sao: <path d="M12 3.8l2.5 5.2 5.7.8-4.1 4 1 5.7-5.1-2.7-5.1 2.7 1-5.7-4.1-4 5.7-.8z" />,
  khoa: <path d="M7 11V8a5 5 0 0 1 10 0v3M5.5 11h13v9h-13z" />,
  trai: <path d="M14.5 5l-7 7 7 7" />,
  phai: <path d="M9.5 5l7 7-7 7" />,
  co: <path d="M14.5 4.5l5 5L10 19l-5.5.5L5 14zM12 7l5 5" />,
  hut: <path d="M12 3.5c3.6 4.3 5.8 7.4 5.8 10.6a5.8 5.8 0 0 1-11.6 0C6.2 10.9 8.4 7.8 12 3.5zM9.2 14.4a2.9 2.9 0 0 0 2.6 2.8" />,
  tai: <path d="M12 15.5V4.5M7.5 8.5L12 4l4.5 4.5M5 15v4.5h14V15" />,
  tru: <path d="M5 12h14" />,
  cong: <path d="M12 5v14M5 12h14" />,
  canh: <path d="M12 4l9 16H3zM12 10v4.5M12 17.4v.1" />,
};
export const Icon = ({ ten }: { ten: keyof typeof D }) => (
  <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
    {D[ten]}
  </svg>
);
