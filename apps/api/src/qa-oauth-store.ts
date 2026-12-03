import { createHash } from 'node:crypto';
import type { DocumentSnapshot, Firestore } from 'firebase-admin/firestore';
import { errors, type Adapter, type AdapterPayload } from 'oidc-provider';

export function createOAuthStorage(db: Firestore, namespace: string) {
  const documents = db.collection(`${namespace}_oauth`);
  const read = (snapshot: DocumentSnapshot) => {
    if (!snapshot.exists || (snapshot.get('expiresAt')?.toMillis() ?? Infinity) <= Date.now()) return undefined;
    return snapshot.get('payload') as AdapterPayload;
  };

  return (kind: string): Adapter => {
    const document = (id: string) => documents.doc(createHash('sha256').update(`${kind}\0${id}`).digest('hex'));
    const indexed = (field: string, value: string) => documents.where('kind', '==', kind).where(field, '==', value);
    return {
      async upsert(id, payload, seconds) {
        await document(id).set({
          kind, payload: JSON.parse(JSON.stringify(payload)),
          ...(seconds === undefined ? {} : { expiresAt: new Date(Date.now() + seconds * 1000) }),
          ...(payload.uid ? { uid: payload.uid } : {}),
          ...(payload.grantId ? { grantId: payload.grantId } : {}),
          ...(payload.userCode ? { userCode: payload.userCode } : {})
        });
      },
      async find(id) { return read(await document(id).get()); },
      async findByUid(uid) {
        const result = await indexed('uid', uid).limit(1).get();
        return result.docs[0] ? read(result.docs[0]) : undefined;
      },
      async findByUserCode(userCode) {
        const result = await indexed('userCode', userCode).limit(1).get();
        return result.docs[0] ? read(result.docs[0]) : undefined;
      },
      async consume(id) {
        const ref = document(id);
        await db.runTransaction(async transaction => {
          const payload = read(await transaction.get(ref));
          if (!payload || payload.consumed) throw new errors.InvalidGrant('This authorization has already been used or expired.');
          transaction.update(ref, { 'payload.consumed': Math.floor(Date.now() / 1000) });
        });
      },
      async destroy(id) { await document(id).delete(); },
      async revokeByGrantId(grantId) {
        for (;;) {
          const result = await indexed('grantId', grantId).limit(400).get();
          if (result.empty) return;
          const batch = db.batch();
          for (const snapshot of result.docs) batch.delete(snapshot.ref);
          await batch.commit();
          if (result.size < 400) return;
        }
      }
    };
  };
}
