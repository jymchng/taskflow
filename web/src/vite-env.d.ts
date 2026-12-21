/// <reference types="vite/client" />

interface ImportMetaEnv {
  /** Override the default relative `/api` base URL. */
  readonly VITE_API_BASE_URL?: string;
}

interface ImportMeta {
  readonly env: ImportMetaEnv;
}
