import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';

import { HttpUtil } from '@/utils';
import { parseMsg } from '@/utils/zodValidate';
import { keys } from '@/api/queryKeys';
import {
  LandingAliasConfigSchema,
  type LandingAlias,
  type LandingAliasSaveRequest,
} from '@/schemas/traffic';

// Always refetched on mount: the editor starts from a current read, never a cached copy.
export function useLandingAliasesQuery() {
  return useQuery({
    queryKey: keys.traffic.landingAliases(),
    refetchOnMount: 'always',
    queryFn: async () => {
      const msg = await HttpUtil.get('/panel/api/traffic/landingAliases');
      const parsed = parseMsg(
        msg,
        LandingAliasConfigSchema,
        'GET /panel/api/traffic/landingAliases',
      );
      if (!parsed.success || !parsed.obj) {
        throw new Error(parsed.msg || 'Failed to load landing aliases');
      }
      return parsed.obj;
    },
  });
}

// Every landing view reads the table per request, so refetching the traffic tree applies a save.
export function useSaveLandingAliases() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (aliases: LandingAlias[]) => {
      const body: LandingAliasSaveRequest = { aliases };
      return HttpUtil.post('/panel/api/traffic/landingAliases', body, {
        headers: { 'Content-Type': 'application/json' },
      });
    },
    onSuccess: (msg) => {
      if (msg?.success) void queryClient.invalidateQueries({ queryKey: keys.traffic.root() });
    },
  });
}
