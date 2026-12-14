// A rejected branch must not release an allocation while another branch can still probe it.
export async function drain<T>(pending: Promise<T>[]): Promise<T[]> {
  try {
    return await Promise.all(pending);
  } catch (error) {
    await Promise.allSettled(pending);
    throw error;
  }
}
