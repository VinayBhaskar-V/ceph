// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "tools/rbd_mirror/group_replayer/DetachFromGroup.h"
#include "include/Context.h"
#include "include/ceph_assert.h"
#include "cls/rbd/cls_rbd_client.h"
#include "common/debug.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/MirroringWatcher.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/group/RemoveImageRequest.h"
#include "tools/rbd_mirror/ImageReplayer.h"
#include "tools/rbd_mirror/Threads.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::group_replayer::" \
                           << "DetachFromGroup: " << this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace group_replayer {

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

template <typename I>
void DetachFromGroup<I>::send() {
  dout(10) << "group_id=" << m_local_group_id << ", images="
           << m_images.size() << dendl;

  if (m_images.empty()) {
    finish(0);
    return;
  }
  list_group_images();
}

template <typename I>
void DetachFromGroup<I>::list_group_images() {
  dout(10) << dendl;

  librados::ObjectReadOperation op;
  librbd::cls_client::group_image_list_start(&op, m_start_after, MAX_RETURN);

  m_out_bl.clear();
  auto aio_comp = create_rados_callback<
    DetachFromGroup<I>, &DetachFromGroup<I>::handle_list_group_images>(this);
  int r = m_local_io_ctx.aio_operate(
    librbd::util::group_header_name(m_local_group_id), aio_comp, &op,
    &m_out_bl);
  ceph_assert(r == 0);
  aio_comp->release();
}

template <typename I>
void DetachFromGroup<I>::handle_list_group_images(int r) {
  dout(10) << "r=" << r << dendl;

  m_page.clear();
  if (r == 0) {
    auto it = m_out_bl.cbegin();
    r = librbd::cls_client::group_image_list_finish(&it, &m_page);
  }
  if (r < 0) {
    derr << "failed to list group images: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  for (const auto& image : m_page) {
    m_group_images.insert(image.spec);
  }
  if (m_page.size() == MAX_RETURN) {
    m_start_after = m_page.back().spec;
    list_group_images();
    return;
  }

  next_image();
}

template <typename I>
void DetachFromGroup<I>::next_image() {
  if (m_images.empty()) {
    notify_detach();
    return;
  }

  m_image = m_images.front();
  m_images.pop_front();

  dout(10) << "image_id=" << m_image.first.image_id
           << ", global_image_id=" << m_image.second << dendl;
  stop_image_replayer();
}

template <typename I>
void DetachFromGroup<I>::stop_image_replayer() {
  dout(10) << dendl;

  // Take the group ImageReplayer out of the list first, so the GroupReplayer
  // image replayer check never sees it while it is stopping. It is stopped
  // and destroyed here through the saved pointer. A standalone replayer must
  // not run next to it once the image leaves the group.
  // The node is spliced, not erased: the ImageReplayer keeps a reference to
  // the IoCtx stored in the node, so the node must stay alive until the
  // replayer is destroyed.
  m_image_replayer = nullptr;
  if (m_image_replayers != nullptr) {
    for (auto it = m_image_replayers->begin(); it != m_image_replayers->end();
         ++it) {
      if (it->second != nullptr &&
          it->second->get_global_image_id() == m_image.second) {
        m_image_replayer = it->second;
        m_stopping_replayers.splice(m_stopping_replayers.end(),
                                    *m_image_replayers, it);
        break;
      }
    }
  }

  if (m_image_replayer == nullptr) {
    // Already released by a previous attempt.
    dout(10) << "no image replayer for " << m_image.second << dendl;
    remove_group_image();
    return;
  }

  // An already stopped replayer completes with -EINVAL, which is fine here.
  // Continue from the work queue, not from the replayer's own stop callback,
  // since the replayer is destroyed in the handler.
  auto ctx = new LambdaContext([this](int) {
    m_threads->work_queue->queue(
      create_context_callback<
        DetachFromGroup<I>,
        &DetachFromGroup<I>::handle_stop_image_replayer>(this), 0);
  });
  m_image_replayer->stop(ctx);
}

template <typename I>
void DetachFromGroup<I>::handle_stop_image_replayer(int r) {
  dout(10) << "r=" << r << dendl;

  ceph_assert(m_image_replayer != nullptr);
  ceph_assert(m_image_replayer->is_stopped());
  m_image_replayer->destroy();
  m_image_replayer = nullptr;
  m_stopping_replayers.clear();

  remove_group_image();
}

template <typename I>
void DetachFromGroup<I>::remove_group_image() {
  dout(10) << dendl;

  // A previous attempt can have removed the image already. Do not call
  // RemoveImageRequest then: it would re-create the group entry.
  if (m_group_images.erase(m_image.first) == 0) {
    dout(10) << "image_id=" << m_image.first.image_id
             << " is not a group member anymore" << dendl;
    set_standalone();
    return;
  }

  int r = librbd::util::create_ioctx(m_local_io_ctx, "local image pool",
                                     m_image.first.pool_id, {},
                                     &m_image_io_ctx);
  if (r < 0) {
    derr << "failed to open local image pool " << m_image.first.pool_id
         << ": " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  auto ctx = create_context_callback<
    DetachFromGroup<I>,
    &DetachFromGroup<I>::handle_remove_group_image>(this);
  auto req = librbd::group::RemoveImageRequest<I>::create(
    m_local_io_ctx, m_local_group_id, m_image_io_ctx, m_image.first.image_id,
    ctx);
  req->send();
}

template <typename I>
void DetachFromGroup<I>::handle_remove_group_image(int r) {
  dout(10) << "r=" << r << dendl;

  if (r < 0) {
    derr << "failed to remove image from group: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  set_standalone();
}

template <typename I>
void DetachFromGroup<I>::set_standalone() {
  dout(10) << dendl;

  // Mirror metadata is read synchronously. Run on the work queue, outside of
  // the RADOS completion that finished the group removal.
  auto ctx = new LambdaContext([this](int) {
    cls::rbd::MirrorImage mirror_image;
    int r = librbd::cls_client::mirror_image_get(
      &m_local_io_ctx, m_image.first.image_id, &mirror_image);
    if (r == -ENOENT) {
      // The image is gone, nothing left to detach.
      dout(10) << "mirror image metadata is gone" << dendl;
      handle_set_standalone(0);
      return;
    } else if (r < 0) {
      handle_set_standalone(r);
      return;
    }

    if (mirror_image.state != cls::rbd::MIRROR_IMAGE_STATE_ENABLED) {
      // An image that is being disabled or removed is handled by the image
      // removal path and must not become a standalone replay candidate.
      dout(10) << "mirror image state=" << mirror_image.state
               << ", skipping" << dendl;
      handle_set_standalone(0);
      return;
    }

    if (mirror_image.type != cls::rbd::MIRROR_IMAGE_TYPE_STANDALONE) {
      mirror_image.type = cls::rbd::MIRROR_IMAGE_TYPE_STANDALONE;
      r = librbd::cls_client::mirror_image_set(
        &m_local_io_ctx, m_image.first.image_id, mirror_image);
      if (r < 0) {
        handle_set_standalone(r);
        return;
      }
    }

    // The notification is sent for every enabled image, even if the type was
    // already standalone: a previous attempt can have stopped before it.
    m_detached_images.emplace_back(m_image.first.image_id,
                                   mirror_image.global_image_id);
    handle_set_standalone(0);
  });
  m_threads->work_queue->queue(ctx, 0);
}

template <typename I>
void DetachFromGroup<I>::handle_set_standalone(int r) {
  dout(10) << "r=" << r << dendl;

  if (r < 0) {
    derr << "failed to set image mirror type to standalone: "
         << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  next_image();
}

template <typename I>
void DetachFromGroup<I>::notify_detach() {
  dout(10) << "detached images=" << m_detached_images.size() << dendl;

  if (m_detached_images.empty()) {
    finish(0);
    return;
  }

  auto ctx = create_context_callback<
    DetachFromGroup<I>, &DetachFromGroup<I>::handle_notify_detach>(this);
  auto gather = new C_Gather(g_ceph_context, ctx);
  for (const auto& [image_id, global_image_id] : m_detached_images) {
    librbd::MirroringWatcher<I>::notify_group_membership_updated(
      m_local_io_ctx, image_id, global_image_id, m_local_group_id,
      m_global_group_id, m_group_images.size(),
      librbd::mirroring_watcher::GROUP_MEMBERSHIP_DETACH, gather->new_sub());
  }
  gather->activate();
}

template <typename I>
void DetachFromGroup<I>::handle_notify_detach(int r) {
  dout(10) << "r=" << r << dendl;

  if (r < 0) {
    derr << "failed to send detach notification: " << cpp_strerror(r)
         << dendl;
  }
  finish(r);
}

template <typename I>
void DetachFromGroup<I>::finish(int r) {
  dout(10) << "r=" << r << dendl;

  m_on_finish->complete(r);
  delete this;
}

} // namespace group_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::group_replayer::DetachFromGroup<librbd::ImageCtx>;
