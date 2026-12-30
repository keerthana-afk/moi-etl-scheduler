import { ReactNode } from "react";
import { Tag } from "antd";
import { useSelector } from "react-redux";
import CommonBreadcrumb from "../../common/breadcrumb";
import { RootState } from "../../core/data/redux/store";
import { permissionSchema } from "../../core/data/constants";

type Props = { title: string; actions?: ReactNode; children: ReactNode; breadcrumb?: string[]; badge?: ReactNode; fluidOnMobile?: boolean };

export function useEtlCanApproveNative() {
  const perms = useSelector((s: RootState) => (s as any).auth?.permissions || []) as string[];
  return perms.includes(permissionSchema.APPROVE_ETL_NATIVE);
}

export function useEtlCanManage() {
  const perms = useSelector((s: RootState) => (s as any).auth?.permissions || []) as string[];
  return perms.includes(permissionSchema.MANAGE_ETL_SCHEDULER);
}

// Common page frame for every ETL Scheduler page (breadcrumb, title actions, shared styles).
export default function EtlShell({ title, actions, children, breadcrumb, badge, fluidOnMobile }: Props) {
  return (
    <div className={fluidOnMobile ? "page-wrapper etl-mobile-page" : "page-wrapper"}>
      <div className="content etl-scheduler">
        <style>{`
          .etl-scheduler .ant-btn-primary:not(.ant-btn-dangerous) { background-color: var(--primary-color); border-color: var(--primary-color); }
          .etl-scheduler .etl-card { background: #fff; border: 1px solid #eef0f3; border-radius: 10px; }
          .etl-scheduler .etl-kpi { background: #fff; border: 1px solid #eef0f3; border-radius: 10px; padding: 14px 16px; height: 100%; }
          .etl-scheduler .etl-kpi .v { font-size: 24px; font-weight: 600; line-height: 1.2; }
          .etl-scheduler .etl-kpi .l { color: #6b7280; font-size: 13px; }
          .etl-scheduler .etl-section-title { font-size: 12px; font-weight: 600; text-transform: uppercase; letter-spacing: .04em; color: #6b7280; margin: 0 0 8px; }
          .etl-scheduler .etl-check { display: flex; gap: 10px; align-items: flex-start; padding: 10px 0; border-bottom: 1px solid #f1f3f5; }
          .etl-scheduler .etl-check:last-child { border-bottom: 0; }
          .etl-scheduler .etl-mono { font-family: ui-monospace, SFMono-Regular, Consolas, monospace; font-size: 12.5px; }
          @media (max-width: 767px) {
            body .page-wrapper.etl-mobile-page:has(> .etl-scheduler) { margin-left: 0 !important; }
          }
        `}</style>
        <div className="flex justify-between items-start w-full gap-3 flex-wrap">
          <div className="flex items-center gap-2">
            <CommonBreadcrumb data={(breadcrumb || ["ETL Scheduler", title]).map((t) => ({ title: t }))} title={title} />
            {badge}
          </div>
          {actions && <div className="flex gap-2 items-center flex-wrap">{actions}</div>}
        </div>
        {children}
      </div>
    </div>
  );
}

export const gqlError = (e: any) =>
  e?.graphQLErrors?.[0]?.message || e?.networkError?.result?.errors?.[0]?.message || e?.message || "Something went wrong";

export const PhaseTag = ({ status, phase }: { status: "available" | "preview" | "planned"; phase: number }) =>
  status === "available" ? (
    <Tag color="green" className="m-0">Available</Tag>
  ) : status === "preview" ? (
    <Tag color="blue" className="m-0">Preview · full in Phase {phase}</Tag>
  ) : (
    <Tag className="m-0">Planned · Phase {phase}</Tag>
  );
