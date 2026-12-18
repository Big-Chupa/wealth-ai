export function BrandLogo() {
  return (
    <svg className="brandLogo" aria-hidden="true" width={50} height={50} viewBox="0 0 64 64" fill="none">
      <defs>
        <linearGradient
          id="brainLeft"
          x1="6"
          y1="8"
          x2="32"
          y2="56"
          gradientUnits="userSpaceOnUse"
        >
          <stop offset="0%" stopColor="#38BDF8" />
          <stop offset="100%" stopColor="#0284C7" />
        </linearGradient>
        <linearGradient
          id="brainRight"
          x1="32"
          y1="8"
          x2="58"
          y2="56"
          gradientUnits="userSpaceOnUse"
        >
          <stop offset="0%" stopColor="#2DD4BF" />
          <stop offset="100%" stopColor="#10B981" />
        </linearGradient>
      </defs>

      <circle
        cx="32"
        cy="32"
        r="29"
        fill="rgba(30, 214, 255, 0.08)"
        stroke="rgba(56, 189, 248, 0.35)"
        strokeWidth="1"
      />

      <path
        d="M30 11C23.5 11 18.5 14.5 17 19.5C13 20.5 10 24.5 10 29.5C10 33 11.8 36 14.5 37.8C13.8 42.5 16.5 47.5 21.5 49.5C23.5 52 26.5 53 30 53V11Z"
        fill="url(#brainLeft)"
        opacity={0.92}
      />
      <path
        d="M34 11C40.5 11 45.5 14.5 47 19.5C51 20.5 54 24.5 54 29.5C54 33 52.2 36 49.5 37.8C50.2 42.5 47.5 47.5 42.5 49.5C40.5 52 37.5 53 34 53V11Z"
        fill="url(#brainRight)"
        opacity={0.92}
      />
      <path
        d="M30 20H22L18 24M30 31H17M30 42H21L18 45M34 20H42L46 24M34 31H47M34 42H43L46 45"
        stroke="#E0F2FE"
        strokeWidth="1.8"
        strokeLinecap="round"
      />
      <circle cx="18" cy="24" r="2.2" fill="#FFFFFF" />
      <circle cx="17" cy="31" r="2.2" fill="#FFFFFF" />
      <circle cx="18" cy="45" r="2.2" fill="#FFFFFF" />
      <circle cx="46" cy="24" r="2.2" fill="#FFFFFF" />
      <circle cx="47" cy="31" r="2.2" fill="#FFFFFF" />
      <circle cx="46" cy="45" r="2.2" fill="#FFFFFF" />
    </svg>
  );
}
