// A minimal in-memory Firestore for the end-to-end checks: collections, documents, equality and array queries,
// transactions and batches. Not part of the build.
export const collections = new Map<string, Map<string, any>>();
export const table = (name: string) => collections.get(name) ?? collections.set(name, new Map()).get(name)!;
const wrap = (value: any) => value instanceof Date ? { toDate: () => value, toMillis: () => value.getTime() } : value;
const read = (data: any, path: string) => path.split('.').reduce((value, key) => value?.[key], data);
const DELETE = Symbol('delete');
const merge = (target: any, changes: any) => {
  for (const [key, value] of Object.entries(changes)) {
    if (value === DELETE) delete target[key];
    else if (key.includes('.')) { const keys = key.split('.'); let at = target; for (const part of keys.slice(0, -1)) at = at[part] ??= {}; at[keys.at(-1)!] = value; }
    else target[key] = value;
  }
  return target;
};
const snapshot = (name: string, id: string) => {
  const data = table(name).get(id);
  return { exists: data !== undefined, id, ref: doc(name, id), data: () => data === undefined ? undefined : structuredClone(data),
    get: (path: string) => wrap(read(data, path)) };
};
const write = {
  set(name: string, id: string, data: any, options?: { merge?: boolean }) {
    table(name).set(id, options?.merge ? merge(structuredClone(table(name).get(id) ?? {}), data) : structuredClone(data));
  },
  create(name: string, id: string, data: any) {
    if (table(name).has(id)) throw Object.assign(new Error('already exists'), { code: 6 });
    table(name).set(id, structuredClone(data));
  },
  update(name: string, id: string, changes: any) {
    if (!table(name).has(id)) throw Object.assign(new Error('not found'), { code: 5 });
    merge(table(name).get(id), changes);
  },
  delete(name: string, id: string) { table(name).delete(id); }
};
function doc(name: string, id: string): any {
  return { id, collection: name,
    get: async () => snapshot(name, id), set: async (data: any, options?: any) => write.set(name, id, data, options),
    create: async (data: any) => write.create(name, id, data), update: async (changes: any) => write.update(name, id, changes),
    delete: async () => write.delete(name, id) };
}
function query(name: string, filters: [string, string, unknown][] = [], max = Infinity): any {
  return { isQuery: true,
    where: (field: string, op: string, value: unknown) => query(name, [...filters, [field, op, value]], max),
    limit: (count: number) => query(name, filters, count), select: () => query(name, filters, max), orderBy: () => query(name, filters, max),
    async get() {
      const docs = [...table(name).entries()].filter(([, data]) => filters.every(([field, op, value]) =>
        op === 'array-contains' ? (read(data, field) ?? []).includes(value)
          : op === 'array-contains-any' ? (value as unknown[]).some(item => (read(data, field) ?? []).includes(item)) : read(data, field) === value))
        .slice(0, max).map(([id]) => snapshot(name, id));
      return { docs, empty: !docs.length, size: docs.length };
    } };
}
export const db: any = {
  collection: (name: string) => ({ ...query(name), doc: (id: string) => doc(name, id) }),
  async runTransaction(run: any) {
    return run({
      get: (target: any) => target.isQuery ? target.get() : target.get(),
      getAll: (...refs: any[]) => Promise.all(refs.map(ref => ref.get())),
      set: (ref: any, data: any, options?: any) => write.set(ref.collection, ref.id, data, options),
      create: (ref: any, data: any) => write.create(ref.collection, ref.id, data),
      update: (ref: any, changes: any) => write.update(ref.collection, ref.id, changes),
      delete: (ref: any) => write.delete(ref.collection, ref.id)
    });
  },
  batch() { const refs: any[] = []; return { delete: (ref: any) => refs.push(ref), async commit() { refs.forEach(ref => write.delete(ref.collection, ref.id)); } }; },
  getAll: (...refs: any[]) => Promise.all(refs.map((ref: any) => ref.get()))
};

