import { useQuery } from '@tanstack/react-query';
import { z } from 'zod';

import { HttpUtil } from '@/utils';
import { parseMsg } from '@/utils/zodValidate';
import { keys } from '@/api/queryKeys';
import { ClientAccountViewSchema } from '@/schemas/clientAccount';

const ClientAccountListSchema = z.array(ClientAccountViewSchema);

export function useClientAccountsQuery() {
  return useQuery({
    queryKey: keys.clients.accounts(),
    queryFn: async () => {
      const msg = await HttpUtil.get('/panel/api/accounts/list');
      // Strict: callers decide between matrix and raw views from this list, so a malformed body must fail.
      const parsed = parseMsg(msg, ClientAccountListSchema, 'GET /panel/api/accounts/list', {
        strict: true,
      });
      if (!parsed.success || !parsed.obj) {
        throw new Error(parsed.msg || 'Failed to load logical accounts');
      }
      return parsed.obj;
    },
    staleTime: 60_000,
  });
}
