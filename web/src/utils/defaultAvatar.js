import { computed } from 'vue'
import { useInfoStore } from '@/stores/info'

export const DEFAULT_USER_AVATAR = '/avatar.svg'

export const useDefaultUserAvatar = () => {
  const infoStore = useInfoStore()
  return computed(() => infoStore.organization?.avatar || DEFAULT_USER_AVATAR)
}