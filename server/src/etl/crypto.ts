import crypto from "crypto";

// AES-256-GCM for connection passwords and secret environment variables.
// Key: ETL_SECRET_KEY, falling back to the existing CRYPTO_SECRET_KEY. Changing the key makes saved secrets unreadable.
const PREFIX = "v1:";

const key = () => {
  const secret = process.env.ETL_SECRET_KEY || process.env.CRYPTO_SECRET_KEY;
  if (!secret) throw new Error("ETL secrets need ETL_SECRET_KEY (or CRYPTO_SECRET_KEY) in the server environment");
  return crypto.createHash("sha256").update(secret, "utf8").digest();
};

export const encrypt = (plain: string): string => {
  const iv = crypto.randomBytes(12);
  const cipher = crypto.createCipheriv("aes-256-gcm", key(), iv);
  const data = Buffer.concat([cipher.update(plain, "utf8"), cipher.final()]);
  return PREFIX + Buffer.concat([iv, cipher.getAuthTag(), data]).toString("base64");
};

export const decrypt = (value: string | null | undefined): string | null => {
  if (!value) return null;
  if (!value.startsWith(PREFIX)) throw new Error("Unsupported secret format");
  const raw = Buffer.from(value.slice(PREFIX.length), "base64");
  const decipher = crypto.createDecipheriv("aes-256-gcm", key(), raw.subarray(0, 12));
  decipher.setAuthTag(raw.subarray(12, 28));
  return Buffer.concat([decipher.update(raw.subarray(28)), decipher.final()]).toString("utf8");
};

export const encryptJson = (value: Record<string, unknown>) => encrypt(JSON.stringify(value));
export const decryptJson = <T = Record<string, any>>(value: string | null | undefined): T => {
  const text = decrypt(value);
  return (text ? JSON.parse(text) : {}) as T;
};

// Replace every secret value in a text (logs, error messages) with ***.
export const maskSecrets = (text: string, secrets: string[]) => {
  let out = text;
  for (const s of secrets) {
    if (s && s.length >= 3) out = out.split(s).join("***");
  }
  return out;
};
