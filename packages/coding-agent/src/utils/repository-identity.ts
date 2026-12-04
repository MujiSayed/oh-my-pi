/**
 * `host/path` of a git remote URL, lowercased and without a `.git` suffix: the
 * same repository reads the same whether its remote is spelled scp-style
 * (`git@host:owner/repo.git`) or as a URL (`https://host/owner/repo`).
 */
export function repositoryIdentity(value: string): string {
	const trimmed = value
		.trim()
		.replace(/\/+$/, "")
		.replace(/\.git$/, "");
	const scpStyle = trimmed.match(/^[^@]+@([^:]+):(.+)$/);
	if (scpStyle) return `${scpStyle[1]!.toLowerCase()}/${scpStyle[2]!.replace(/^\/+/, "").toLowerCase()}`;
	try {
		const parsed = new URL(trimmed);
		return `${parsed.hostname.toLowerCase()}/${parsed.pathname.replace(/^\/+/, "").toLowerCase()}`;
	} catch {
		return trimmed.toLowerCase();
	}
}
